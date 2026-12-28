package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/hev/layer/apps/layer-cli/internal/config"
	"github.com/hev/layer/apps/layer-cli/internal/output"
	hevlayer "github.com/hev/layer/clients/go"
	"github.com/spf13/cobra"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	componentGateway  = "gateway"
	componentOperator = "operator"
	componentLuxir    = "luxir"
	componentSlateDB  = "slatedb"

	statusOK            = "ok"
	statusDegraded      = "degraded"
	statusUnreachable   = "unreachable"
	statusNotConfigured = "not configured"

	defaultStatusTimeout   = 5 * time.Second
	defaultStatusNamespace = "layer"
	maxHealthBodyBytes     = 1 << 20
)

var statusComponentOrder = []string{
	componentGateway,
	componentOperator,
	componentLuxir,
	componentSlateDB,
}

type statusFlags struct {
	url         string
	operatorURL string
	luxirURL    string
	slateDBURL  string
	namespace   string
	contextName string
	timeout     time.Duration
	jsonOutput  bool
}

type statusReport struct {
	Healthy    bool              `json:"healthy"`
	CheckedAt  string            `json:"checked_at"`
	GatewayURL string            `json:"gateway_url,omitempty"`
	Namespace  string            `json:"namespace,omitempty"`
	Components []componentStatus `json:"components"`
}

type componentStatus struct {
	Component string `json:"component"`
	Status    string `json:"status"`
	LatencyMs *int64 `json:"latency_ms,omitempty"`
	Endpoint  string `json:"endpoint,omitempty"`
	Detail    string `json:"detail,omitempty"`
	Error     string `json:"error,omitempty"`

	duration *time.Duration
}

type gatewayProbeResult struct {
	status           componentStatus
	embedded         map[string]componentStatus
	readyChecked     bool
	storeUnavailable bool
}

type statusTargets struct {
	gatewayURL         string
	gatewayURLExplicit bool
	apiKey             string
	operatorURL        string
	luxirURL           string
	slateDBURL         string
	namespace          string
	namespaceExplicit  bool
	contextName        string
	timeout            time.Duration
}

func newStatusCommand(app App, flags *globalFlags) *cobra.Command {
	sf := &statusFlags{
		timeout: defaultStatusTimeout,
	}
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Probe health of gateway, operator, Luxir, and SlateDB",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return app.runStatus(cmd, flags, sf)
		},
	}
	cmd.Flags().StringVar(&sf.url, "url", "", "Gateway base URL (env LAYER_GATEWAY_URL; overrides --base-url)")
	cmd.Flags().StringVar(&sf.operatorURL, "operator-url", "", "Operator health base URL (env LAYER_OPERATOR_URL)")
	cmd.Flags().StringVar(&sf.luxirURL, "luxir-url", "", "Luxir health base URL (env LAYER_LUXIR_URL)")
	cmd.Flags().StringVar(&sf.slateDBURL, "slatedb-url", "", "SlateDB health base URL (env LAYER_SLATEDB_HEALTH_URL)")
	cmd.Flags().StringVarP(&sf.namespace, "namespace", "n", "", "Kubernetes namespace for cluster component discovery (env NAMESPACE)")
	cmd.Flags().StringVar(&sf.contextName, "context", "", "Kubeconfig context for cluster component discovery")
	cmd.Flags().DurationVar(&sf.timeout, "timeout", defaultStatusTimeout, "Per-component probe timeout")
	cmd.Flags().BoolVar(&sf.jsonOutput, "json", false, "Output status as JSON")
	return cmd
}

func (app App) runStatus(cmd *cobra.Command, flags *globalFlags, sf *statusFlags) error {
	if sf.timeout <= 0 {
		return usagef("--timeout must be greater than zero")
	}
	format, err := app.outputFormat(flags)
	if err != nil {
		return err
	}
	if sf.jsonOutput {
		if flagChanged(cmd, "output") && format != output.JSON {
			return usagef("--json cannot be combined with --output %s", format)
		}
		format = output.JSON
	}

	targets, err := app.resolveStatusTargets(cmd, flags, sf)
	if err != nil {
		return err
	}

	report := app.collectStatus(cmd.Context(), targets)
	if err := emitStatusReport(cmd.OutOrStdout(), format, report); err != nil {
		return err
	}
	if !report.Healthy {
		return cliError{message: unhealthyStatusMessage(report), code: ExitFailed}
	}
	return nil
}

func (app App) resolveStatusTargets(cmd *cobra.Command, flags *globalFlags, sf *statusFlags) (statusTargets, error) {
	req := config.ResolveRequest{
		EnvName:          flags.envName,
		EnvNameSet:       flagChanged(cmd, "env"),
		BaseURL:          flags.baseURL,
		BaseURLSet:       flagChanged(cmd, "base-url"),
		APIKey:           flags.apiKey,
		APIKeySet:        flagChanged(cmd, "api-key"),
		KubeContext:      sf.contextName,
		KubeContextSet:   flagChanged(cmd, "context"),
		KubeNamespace:    sf.namespace,
		KubeNamespaceSet: flagChanged(cmd, "namespace"),
	}
	resolved, err := config.Resolve(app.opts.HomeDir, app.opts.Env, req)
	if err != nil {
		return statusTargets{}, err
	}

	env := app.opts.Env
	gatewayURL := resolved.BaseURL
	gatewayExplicit := flagChanged(cmd, "base-url") ||
		strings.TrimSpace(env["LAYER_BASE_URL"]) != "" ||
		strings.TrimSpace(env["HEVLAYER_BASE_URL"]) != "" ||
		resolved.ConfigUsed

	if flagChanged(cmd, "url") {
		gatewayURL = strings.TrimSpace(sf.url)
		gatewayExplicit = true
	} else if !flagChanged(cmd, "base-url") {
		if gwEnv := strings.TrimSpace(env["LAYER_GATEWAY_URL"]); gwEnv != "" {
			gatewayURL = gwEnv
			gatewayExplicit = true
		}
	}
	if strings.TrimSpace(gatewayURL) == "" {
		gatewayURL = hevlayer.DefaultBaseURL
	}

	apiKey := strings.TrimSpace(resolved.APIKey)
	if apiKey == "" && !flagChanged(cmd, "api-key") {
		apiKey = strings.TrimSpace(env["LAYER_GATEWAY_API_KEY"])
	}

	operatorURL := strings.TrimSpace(sf.operatorURL)
	if operatorURL == "" {
		operatorURL = strings.TrimSpace(env["LAYER_OPERATOR_URL"])
	}
	luxirURL := strings.TrimSpace(sf.luxirURL)
	if luxirURL == "" {
		luxirURL = strings.TrimSpace(env["LAYER_LUXIR_URL"])
	}
	slateDBURL := strings.TrimSpace(sf.slateDBURL)
	if slateDBURL == "" {
		slateDBURL = strings.TrimSpace(env["LAYER_SLATEDB_HEALTH_URL"])
	}
	if slateDBURL == "" {
		if candidate := strings.TrimSpace(env["LAYER_SLATEDB_URL"]); isHTTPURL(candidate) {
			slateDBURL = candidate
		}
	}

	namespace := strings.TrimSpace(sf.namespace)
	if namespace == "" {
		namespace = strings.TrimSpace(env["NAMESPACE"])
	}
	if namespace == "" {
		namespace = strings.TrimSpace(resolved.KubeNamespace)
	}
	namespaceExplicit := flagChanged(cmd, "namespace") || flagChanged(cmd, "context")

	return statusTargets{
		gatewayURL:         strings.TrimRight(gatewayURL, "/"),
		gatewayURLExplicit: gatewayExplicit,
		apiKey:             apiKey,
		operatorURL:        strings.TrimRight(operatorURL, "/"),
		luxirURL:           strings.TrimRight(luxirURL, "/"),
		slateDBURL:         strings.TrimRight(slateDBURL, "/"),
		namespace:          namespace,
		namespaceExplicit:  namespaceExplicit,
		contextName:        strings.TrimSpace(resolved.KubeContext),
		timeout:            sf.timeout,
	}, nil
}

func (app App) collectStatus(ctx context.Context, targets statusTargets) statusReport {
	httpClient := &http.Client{}
	results := make(map[string]componentStatus, len(statusComponentOrder))
	var mu sync.Mutex
	var gwResult gatewayProbeResult

	// Phase 1: probe gateway (when URL is explicit or cluster discovery is not replacing it)
	// and any explicitly configured component URLs concurrently.
	var wg sync.WaitGroup
	probeGatewayHTTP := targets.gatewayURLExplicit || !targets.namespaceExplicit
	if probeGatewayHTTP {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res := probeGateway(ctx, httpClient, targets.gatewayURL, targets.apiKey, targets.timeout)
			mu.Lock()
			gwResult = res
			results[componentGateway] = res.status
			mu.Unlock()
		}()
	}

	if targets.operatorURL != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st := probeHTTPComponent(ctx, httpClient, componentOperator, targets.operatorURL, []string{"/readyz", "/healthz"}, "", targets.timeout)
			mu.Lock()
			results[componentOperator] = st
			mu.Unlock()
		}()
	}

	if targets.luxirURL != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st := probeHTTPComponent(ctx, httpClient, componentLuxir, targets.luxirURL, []string{"/health"}, "", targets.timeout)
			mu.Lock()
			results[componentLuxir] = st
			mu.Unlock()
		}()
	}

	if targets.slateDBURL != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st := probeHTTPComponent(ctx, httpClient, componentSlateDB, targets.slateDBURL, []string{"/healthz", "/health"}, "", targets.timeout)
			mu.Lock()
			results[componentSlateDB] = st
			mu.Unlock()
		}()
	}
	wg.Wait()

	// Phase 2: consume any downstream component statuses embedded in the gateway health response.
	for _, name := range []string{componentOperator, componentLuxir, componentSlateDB} {
		if _, already := results[name]; already {
			continue
		}
		if embedded, ok := gwResult.embedded[name]; ok {
			results[name] = embedded
		}
	}

	// Phase 3: if Luxir is still unresolved and the gateway is reachable, inspect /v2/vectorstores.
	if _, hasLuxir := results[componentLuxir]; !hasLuxir && probeGatewayHTTP && gwResult.status.Status != statusUnreachable {
		if st, ok := discoverLuxirFromGateway(ctx, httpClient, targets.gatewayURL, targets.apiKey, targets.timeout, gwResult); ok {
			results[componentLuxir] = st
		}
	}

	// Phase 4: Kubernetes discovery for remaining unresolved components when requested or kubeconfig is present.
	missing := missingComponents(results)
	kubeNamespaceUsed := ""
	if len(missing) > 0 && app.shouldProbeKube(targets) {
		kubeResults, resolvedNS := app.probeKubeComponents(ctx, targets, missing)
		kubeNamespaceUsed = resolvedNS
		for name, st := range kubeResults {
			if _, exists := results[name]; !exists {
				results[name] = st
			}
		}
	}

	// If gateway was skipped in Phase 1 (namespace-only invocation) and Kubernetes had no gateway pod,
	// fall back to probing the default gateway URL over HTTP.
	if _, hasGateway := results[componentGateway]; !hasGateway {
		res := probeGateway(ctx, httpClient, targets.gatewayURL, targets.apiKey, targets.timeout)
		gwResult = res
		results[componentGateway] = res.status
		for _, name := range []string{componentOperator, componentLuxir, componentSlateDB} {
			if _, already := results[name]; !already {
				if embedded, ok := gwResult.embedded[name]; ok {
					results[name] = embedded
				}
			}
		}
		if _, hasLuxir := results[componentLuxir]; !hasLuxir && gwResult.status.Status != statusUnreachable {
			if st, ok := discoverLuxirFromGateway(ctx, httpClient, targets.gatewayURL, targets.apiKey, targets.timeout, gwResult); ok {
				results[componentLuxir] = st
			}
		}
	}

	// Phase 5: assign honest "not configured" status to any remaining unresolved optional components.
	defaults := map[string]string{
		componentOperator: "no operator endpoint configured",
		componentLuxir:    "no Luxir endpoint configured",
		componentSlateDB:  "no SlateDB endpoint configured",
	}
	ordered := make([]componentStatus, 0, len(statusComponentOrder))
	healthy := true
	for _, name := range statusComponentOrder {
		st, ok := results[name]
		if !ok {
			st = componentStatus{
				Component: name,
				Status:    statusNotConfigured,
				Detail:    defaults[name],
			}
		}
		if name == componentGateway {
			if st.Status != statusOK {
				healthy = false
			}
		} else if st.Status == statusDegraded || st.Status == statusUnreachable {
			healthy = false
		}
		ordered = append(ordered, st)
	}

	report := statusReport{
		Healthy:    healthy,
		CheckedAt:  time.Now().UTC().Format(time.RFC3339),
		Components: ordered,
	}
	if !strings.HasPrefix(results[componentGateway].Endpoint, "k8s://") {
		report.GatewayURL = targets.gatewayURL
	}
	if kubeNamespaceUsed != "" {
		report.Namespace = kubeNamespaceUsed
	} else if targets.namespaceExplicit {
		report.Namespace = targets.namespace
	}
	return report
}

func missingComponents(results map[string]componentStatus) []string {
	var out []string
	for _, name := range statusComponentOrder {
		if _, ok := results[name]; !ok {
			out = append(out, name)
		}
	}
	return out
}

func probeGateway(ctx context.Context, client *http.Client, baseURL, apiKey string, timeout time.Duration) gatewayProbeResult {
	paths := []string{"/ready", "/health"}
	if hasCustomPath(baseURL) {
		paths = []string{""}
	}

	var lastStatus componentStatus
	var lastEmbedded map[string]componentStatus
	readyChecked := false
	storeUnavailable := false

	for i, path := range paths {
		endpoint := joinProbeURL(baseURL, path)
		probePath := path
		if probePath == "" {
			probePath = pathOf(endpoint)
		}
		start := time.Now()
		code, body, err := doProbeGET(ctx, client, endpoint, apiKey, timeout)
		elapsed := time.Since(start)
		if err != nil {
			return gatewayProbeResult{
				status: componentStatus{
					Component: componentGateway,
					Status:    statusUnreachable,
					LatencyMs: durationMsPtr(elapsed),
					Endpoint:  endpoint,
					Error:     formatProbeError(err, timeout),
					duration:  &elapsed,
				},
			}
		}
		if code == http.StatusNotFound && i < len(paths)-1 {
			continue
		}
		if path == "/ready" {
			readyChecked = true
		}

		parsedStatus, version, detail, errText, embedded := parseHealthBody(code, body, probePath, endpoint)
		if path == "/ready" && code == http.StatusServiceUnavailable && strings.Contains(strings.ToLower(detail), "store_unavailable") {
			storeUnavailable = true
			// Best-effort /health check to retrieve gateway version while reporting degraded readiness.
			if version == "" {
				if hCode, hBody, hErr := doProbeGET(ctx, client, joinProbeURL(baseURL, "/health"), apiKey, timeout); hErr == nil && hCode >= 200 && hCode < 300 {
					_, hVer, _, _, hEmb := parseHealthBody(hCode, hBody, "/health", joinProbeURL(baseURL, "/health"))
					if hVer != "" {
						version = hVer
					}
					if len(embedded) == 0 && len(hEmb) > 0 {
						embedded = hEmb
					}
				}
			}
			if version != "" {
				detail = fmt.Sprintf("v%s (store_unavailable)", strings.TrimPrefix(version, "v"))
			}
		} else if version != "" && parsedStatus == statusOK {
			detail = fmt.Sprintf("v%s (%s)", strings.TrimPrefix(version, "v"), probePath)
		} else if version != "" && detail != "" && !strings.Contains(detail, version) {
			detail = fmt.Sprintf("v%s (%s)", strings.TrimPrefix(version, "v"), detail)
		}

		lastStatus = componentStatus{
			Component: componentGateway,
			Status:    parsedStatus,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  endpoint,
			Detail:    detail,
			Error:     errText,
			duration:  &elapsed,
		}
		lastEmbedded = embedded
		break
	}

	return gatewayProbeResult{
		status:           lastStatus,
		embedded:         lastEmbedded,
		readyChecked:     readyChecked,
		storeUnavailable: storeUnavailable,
	}
}

func probeHTTPComponent(ctx context.Context, client *http.Client, component, baseURL string, paths []string, apiKey string, timeout time.Duration) componentStatus {
	if hasCustomPath(baseURL) {
		paths = []string{""}
	}
	for i, path := range paths {
		endpoint := joinProbeURL(baseURL, path)
		probePath := path
		if probePath == "" {
			probePath = pathOf(endpoint)
		}
		start := time.Now()
		code, body, err := doProbeGET(ctx, client, endpoint, apiKey, timeout)
		elapsed := time.Since(start)
		if err != nil {
			return componentStatus{
				Component: component,
				Status:    statusUnreachable,
				LatencyMs: durationMsPtr(elapsed),
				Endpoint:  endpoint,
				Error:     formatProbeError(err, timeout),
				duration:  &elapsed,
			}
		}
		if code == http.StatusNotFound && i < len(paths)-1 {
			continue
		}
		status, version, detail, errText, _ := parseHealthBody(code, body, probePath, endpoint)
		if version != "" && status == statusOK {
			detail = fmt.Sprintf("v%s (%s)", strings.TrimPrefix(version, "v"), probePath)
		}
		return componentStatus{
			Component: component,
			Status:    status,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  endpoint,
			Detail:    detail,
			Error:     errText,
			duration:  &elapsed,
		}
	}
	return componentStatus{
		Component: component,
		Status:    statusUnreachable,
		Endpoint:  baseURL,
		Error:     "no health endpoint responded",
	}
}

func discoverLuxirFromGateway(ctx context.Context, client *http.Client, gatewayURL, apiKey string, timeout time.Duration, gw gatewayProbeResult) (componentStatus, bool) {
	endpoint := joinProbeURL(gatewayURL, "/v2/vectorstores")
	start := time.Now()
	code, body, err := doProbeGET(ctx, client, endpoint, apiKey, timeout)
	elapsed := time.Since(start)
	if err != nil || code < 200 || code >= 300 {
		return componentStatus{}, false
	}

	var payload struct {
		Vectorstores []struct {
			Name     string `json:"name"`
			Kind     string `json:"kind"`
			Default  bool   `json:"default"`
			Endpoint struct {
				URL string `json:"url"`
			} `json:"endpoint"`
			Status struct {
				Reachable *bool `json:"reachable"`
			} `json:"status"`
		} `json:"vectorstores"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return componentStatus{}, false
	}
	if len(payload.Vectorstores) == 0 {
		return componentStatus{}, false
	}

	luxirIdx := -1
	for i, vs := range payload.Vectorstores {
		if strings.EqualFold(vs.Kind, "luxir") {
			luxirIdx = i
			if vs.Default {
				break
			}
		}
	}
	if luxirIdx == -1 {
		primaryKind := payload.Vectorstores[0].Kind
		for _, vs := range payload.Vectorstores {
			if vs.Default && vs.Kind != "" {
				primaryKind = vs.Kind
				break
			}
		}
		return componentStatus{
			Component: componentLuxir,
			Status:    statusNotConfigured,
			Detail:    fmt.Sprintf("active vector store is %s", primaryKind),
		}, true
	}

	vs := payload.Vectorstores[luxirIdx]
	vsEndpoint := vs.Endpoint.URL
	if vsEndpoint == "" {
		vsEndpoint = endpoint
	}
	if gw.storeUnavailable && (vs.Default || len(payload.Vectorstores) == 1) {
		return componentStatus{
			Component: componentLuxir,
			Status:    statusUnreachable,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  vsEndpoint,
			Detail:    fmt.Sprintf("store %s unavailable (via gateway /ready)", vs.Name),
			Error:     "gateway /ready returned store_unavailable",
			duration:  &elapsed,
		}, true
	}
	if vs.Status.Reachable != nil {
		if *vs.Status.Reachable {
			return componentStatus{
				Component: componentLuxir,
				Status:    statusOK,
				LatencyMs: durationMsPtr(elapsed),
				Endpoint:  vsEndpoint,
				Detail:    fmt.Sprintf("store %s reachable (via gateway)", vs.Name),
				duration:  &elapsed,
			}, true
		}
		return componentStatus{
			Component: componentLuxir,
			Status:    statusDegraded,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  vsEndpoint,
			Detail:    fmt.Sprintf("store %s not reachable", vs.Name),
			Error:     "vectorstore reported unreachable by gateway",
			duration:  &elapsed,
		}, true
	}
	if gw.readyChecked && gw.status.Status == statusOK && (vs.Default || len(payload.Vectorstores) == 1) {
		return componentStatus{
			Component: componentLuxir,
			Status:    statusOK,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  vsEndpoint,
			Detail:    fmt.Sprintf("store %s ready (via gateway /ready)", vs.Name),
			duration:  &elapsed,
		}, true
	}
	return componentStatus{}, false
}

func (app App) shouldProbeKube(targets statusTargets) bool {
	if targets.namespaceExplicit {
		return true
	}
	if strings.TrimSpace(app.opts.Env["KUBECONFIG"]) != "" {
		return true
	}
	if app.opts.HomeDir != "" {
		if info, err := os.Stat(filepath.Join(app.opts.HomeDir, ".kube", "config")); err == nil && !info.IsDir() {
			return true
		}
	}
	return false
}

func (app App) kubeClientConfig(targets statusTargets) (*rest.Config, string, error) {
	loadingRules := &clientcmd.ClientConfigLoadingRules{}
	if kubeconfig := strings.TrimSpace(app.opts.Env["KUBECONFIG"]); kubeconfig != "" {
		loadingRules.Precedence = filepath.SplitList(kubeconfig)
	} else if app.opts.HomeDir != "" {
		loadingRules.ExplicitPath = filepath.Join(app.opts.HomeDir, ".kube", "config")
	}
	overrides := &clientcmd.ConfigOverrides{}
	if targets.contextName != "" {
		overrides.CurrentContext = targets.contextName
	}
	clientConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
	namespace := targets.namespace
	if namespace == "" {
		if resolved, _, err := clientConfig.Namespace(); err == nil && strings.TrimSpace(resolved) != "" && resolved != "default" {
			namespace = resolved
		}
	}
	if namespace == "" {
		namespace = defaultStatusNamespace
	}
	cfg, err := clientConfig.ClientConfig()
	if err != nil {
		return nil, namespace, err
	}
	cfg.Timeout = targets.timeout
	return cfg, namespace, nil
}

type kubeComponentSpec struct {
	labelSelector string
	port          string
	paths         []string
}

var kubeComponentSpecs = map[string]kubeComponentSpec{
	componentGateway: {
		labelSelector: "app.kubernetes.io/component=gateway",
		port:          "8080",
		paths:         []string{"/ready", "/health"},
	},
	componentOperator: {
		labelSelector: "app.kubernetes.io/component=operator",
		port:          "8082",
		paths:         []string{"/readyz", "/healthz"},
	},
	componentLuxir: {
		labelSelector: "app.kubernetes.io/component=luxir",
		port:          "9400",
		paths:         []string{"/health"},
	},
	componentSlateDB: {
		labelSelector: "app.kubernetes.io/component=slatedb",
		port:          "8080",
		paths:         []string{"/healthz", "/health"},
	},
}

type kubePodList struct {
	Items []kubePod `json:"items"`
}

type kubePod struct {
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Spec struct {
		Containers []struct {
			Ports []struct {
				Name          string `json:"name"`
				ContainerPort int    `json:"containerPort"`
			} `json:"ports"`
		} `json:"containers"`
	} `json:"spec"`
	Status struct {
		Phase      string `json:"phase"`
		Conditions []struct {
			Type   string `json:"type"`
			Status string `json:"status"`
		} `json:"conditions"`
		ContainerStatuses []struct {
			State struct {
				Waiting *struct {
					Reason string `json:"reason"`
				} `json:"waiting"`
				Terminated *struct {
					Reason string `json:"reason"`
				} `json:"terminated"`
			} `json:"state"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func (app App) probeKubeComponents(ctx context.Context, targets statusTargets, components []string) (map[string]componentStatus, string) {
	cfg, namespace, err := app.kubeClientConfig(targets)
	if err != nil {
		if !targets.namespaceExplicit {
			return nil, ""
		}
		out := make(map[string]componentStatus, len(components))
		for _, name := range components {
			if name == componentGateway && targets.gatewayURLExplicit {
				continue
			}
			out[name] = componentStatus{
				Component: name,
				Status:    statusUnreachable,
				Detail:    fmt.Sprintf("namespace %s", namespace),
				Error:     fmt.Sprintf("kubeconfig unavailable: %v", err),
			}
		}
		return out, namespace
	}

	kubeHTTP, err := rest.HTTPClientFor(cfg)
	if err != nil {
		if !targets.namespaceExplicit {
			return nil, ""
		}
		out := make(map[string]componentStatus, len(components))
		for _, name := range components {
			out[name] = componentStatus{
				Component: name,
				Status:    statusUnreachable,
				Detail:    fmt.Sprintf("namespace %s", namespace),
				Error:     fmt.Sprintf("kubernetes client error: %v", err),
			}
		}
		return out, namespace
	}
	baseHost := strings.TrimRight(cfg.Host, "/")

	out := make(map[string]componentStatus, len(components))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, name := range components {
		spec, ok := kubeComponentSpecs[name]
		if !ok {
			continue
		}
		wg.Add(1)
		go func(comp string, spec kubeComponentSpec) {
			defer wg.Done()
			st, found := probeKubeComponent(ctx, kubeHTTP, baseHost, namespace, comp, spec, targets.timeout, targets.namespaceExplicit)
			if found {
				mu.Lock()
				out[comp] = st
				mu.Unlock()
			}
		}(name, spec)
	}
	wg.Wait()
	return out, namespace
}

func probeKubeComponent(ctx context.Context, kubeHTTP *http.Client, baseHost, namespace, component string, spec kubeComponentSpec, timeout time.Duration, explicit bool) (componentStatus, bool) {
	listURL := fmt.Sprintf(
		"%s/api/v1/namespaces/%s/pods?labelSelector=%s",
		baseHost,
		url.PathEscape(namespace),
		url.QueryEscape(spec.labelSelector),
	)
	start := time.Now()
	code, body, err := doProbeGET(ctx, kubeHTTP, listURL, "", timeout)
	elapsed := time.Since(start)
	if err != nil {
		if !explicit {
			return componentStatus{}, false
		}
		return componentStatus{
			Component: component,
			Status:    statusUnreachable,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  fmt.Sprintf("k8s://%s/%s", namespace, component),
			Error:     formatProbeError(err, timeout),
			duration:  &elapsed,
		}, true
	}
	if code < 200 || code >= 300 {
		if !explicit {
			return componentStatus{}, false
		}
		_, _, _, errText, _ := parseHealthBody(code, body, "/pods", listURL)
		return componentStatus{
			Component: component,
			Status:    statusUnreachable,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  fmt.Sprintf("k8s://%s/%s", namespace, component),
			Error:     errText,
			duration:  &elapsed,
		}, true
	}

	var pods kubePodList
	if err := json.Unmarshal(body, &pods); err != nil {
		if !explicit {
			return componentStatus{}, false
		}
		return componentStatus{
			Component: component,
			Status:    statusDegraded,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  fmt.Sprintf("k8s://%s/%s", namespace, component),
			Error:     fmt.Sprintf("invalid pod list response: %v", err),
			duration:  &elapsed,
		}, true
	}

	if len(pods.Items) == 0 {
		if component == componentGateway {
			return componentStatus{}, false
		}
		return componentStatus{
			Component: component,
			Status:    statusNotConfigured,
			Detail:    fmt.Sprintf("no %s pods in namespace %s", component, namespace),
		}, true
	}

	readyCount := 0
	var readyPod *kubePod
	for i := range pods.Items {
		pod := &pods.Items[i]
		if isPodReady(pod) {
			readyCount++
			if readyPod == nil {
				readyPod = pod
			}
		}
	}
	total := len(pods.Items)
	if readyPod == nil {
		first := &pods.Items[0]
		return componentStatus{
			Component: component,
			Status:    statusDegraded,
			LatencyMs: durationMsPtr(elapsed),
			Endpoint:  fmt.Sprintf("k8s://%s/pod/%s", namespace, first.Metadata.Name),
			Detail:    fmt.Sprintf("0/%d pods ready (%s: %s)", total, first.Metadata.Name, podPhaseSummary(first)),
			Error:     "no ready pods",
			duration:  &elapsed,
		}, true
	}

	// Probe the ready pod's HTTP health endpoint via the Kubernetes API server proxy.
	port := containerHTTPPort(readyPod, spec.port)
	for i, path := range spec.paths {
		proxyURL := fmt.Sprintf(
			"%s/api/v1/namespaces/%s/pods/http:%s:%s/proxy%s",
			baseHost,
			url.PathEscape(namespace),
			url.PathEscape(readyPod.Metadata.Name),
			url.PathEscape(port),
			path,
		)
		proxyEndpoint := fmt.Sprintf("k8s://%s/pod/%s%s", namespace, readyPod.Metadata.Name, path)
		proxyStart := time.Now()
		pCode, pBody, proxyErr := doProbeGET(ctx, kubeHTTP, proxyURL, "", timeout)
		proxyElapsed := time.Since(proxyStart)
		if proxyErr != nil {
			return componentStatus{
				Component: component,
				Status:    statusDegraded,
				LatencyMs: durationMsPtr(proxyElapsed),
				Endpoint:  proxyEndpoint,
				Detail:    fmt.Sprintf("%d/%d pods ready, probe failed", readyCount, total),
				Error:     formatProbeError(proxyErr, timeout),
				duration:  &proxyElapsed,
			}, true
		}
		if pCode == http.StatusNotFound && i < len(spec.paths)-1 {
			continue
		}
		if pCode == http.StatusForbidden {
			return componentStatus{
				Component: component,
				Status:    statusOK,
				LatencyMs: durationMsPtr(elapsed),
				Endpoint:  fmt.Sprintf("k8s://%s/pod/%s", namespace, readyPod.Metadata.Name),
				Detail:    fmt.Sprintf("%d/%d pods ready (%s)", readyCount, total, readyPod.Metadata.Name),
				duration:  &elapsed,
			}, true
		}

		st, version, detail, errText, _ := parseHealthBody(pCode, pBody, path, proxyEndpoint)
		podSummary := fmt.Sprintf("%d/%d pods ready (%s %s)", readyCount, total, readyPod.Metadata.Name, path)
		if version != "" && st == statusOK {
			podSummary = fmt.Sprintf("v%s, %s", strings.TrimPrefix(version, "v"), podSummary)
		} else if st != statusOK && detail != "" {
			podSummary = fmt.Sprintf("%s: %s", readyPod.Metadata.Name, detail)
		}
		return componentStatus{
			Component: component,
			Status:    st,
			LatencyMs: durationMsPtr(proxyElapsed),
			Endpoint:  proxyEndpoint,
			Detail:    podSummary,
			Error:     errText,
			duration:  &proxyElapsed,
		}, true
	}

	return componentStatus{
		Component: component,
		Status:    statusOK,
		LatencyMs: durationMsPtr(elapsed),
		Endpoint:  fmt.Sprintf("k8s://%s/pod/%s", namespace, readyPod.Metadata.Name),
		Detail:    fmt.Sprintf("%d/%d pods ready (%s)", readyCount, total, readyPod.Metadata.Name),
		duration:  &elapsed,
	}, true
}

func isPodReady(pod *kubePod) bool {
	if pod.Status.Phase != "Running" {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == "Ready" && cond.Status == "True" {
			return true
		}
	}
	return false
}

func podPhaseSummary(pod *kubePod) string {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil && cs.State.Waiting.Reason != "" {
			return cs.State.Waiting.Reason
		}
		if cs.State.Terminated != nil && cs.State.Terminated.Reason != "" {
			return cs.State.Terminated.Reason
		}
	}
	if pod.Status.Phase != "" {
		return pod.Status.Phase
	}
	return "not ready"
}

func containerHTTPPort(pod *kubePod, fallback string) string {
	for _, c := range pod.Spec.Containers {
		for _, p := range c.Ports {
			if p.Name == "http" && p.ContainerPort > 0 {
				return fmt.Sprintf("%d", p.ContainerPort)
			}
		}
	}
	return fallback
}

func doProbeGET(ctx context.Context, client *http.Client, endpoint, apiKey string, timeout time.Duration) (int, []byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json, text/plain;q=0.9, */*;q=0.8")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxHealthBodyBytes))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}

func parseHealthBody(httpCode int, body []byte, probePath, endpoint string) (status, version, detail, errText string, embedded map[string]componentStatus) {
	trimmed := strings.TrimSpace(string(body))
	var raw map[string]json.RawMessage
	if len(trimmed) > 0 && trimmed[0] == '{' {
		_ = json.Unmarshal(body, &raw)
	}

	if raw != nil {
		version = jsonStringField(raw, "version")
		embedded = extractEmbeddedComponents(raw, probePath, endpoint)
	}

	if httpCode >= 200 && httpCode < 300 {
		status = statusOK
		detail = probePath
		if raw != nil {
			if rawStatus := jsonStringField(raw, "status"); rawStatus != "" {
				status = normalizeStatus(rawStatus)
				if status != statusOK {
					detail = rawStatus
				}
			}
			for _, key := range []string{"ready", "healthy", "ok"} {
				if val, ok := jsonBoolField(raw, key); ok && !val {
					status = statusDegraded
					detail = fmt.Sprintf("%s=false", key)
				}
			}
			if msg := firstNonEmptyString(jsonStringField(raw, "detail"), jsonStringField(raw, "message")); msg != "" {
				detail = msg
			} else if state := jsonStringField(raw, "state"); state != "" && status == statusOK {
				detail = state
			}
			if errVal := jsonStringField(raw, "error"); errVal != "" {
				errText = errVal
				if status == statusOK {
					status = statusDegraded
				}
			}
		} else if trimmed != "" && !strings.EqualFold(trimmed, "ok") {
			detail = truncateDetail(trimmed, 80)
		}
		return status, version, detail, errText, embedded
	}

	status = statusDegraded
	errText = fmt.Sprintf("HTTP %d %s", httpCode, http.StatusText(httpCode))
	if raw != nil {
		rawStatus := jsonStringField(raw, "status")
		if rawStatus != "" {
			norm := normalizeStatus(rawStatus)
			if norm == statusUnreachable {
				status = statusUnreachable
			}
			detail = rawStatus
		}
		if msg := firstNonEmptyString(jsonStringField(raw, "error"), jsonStringField(raw, "message"), jsonStringField(raw, "detail")); msg != "" {
			errText = fmt.Sprintf("HTTP %d: %s", httpCode, msg)
		} else if rawStatus != "" {
			errText = fmt.Sprintf("HTTP %d: %s", httpCode, rawStatus)
		} else if readyVal, ok := jsonBoolField(raw, "ready"); ok && !readyVal {
			detail = "ready=false"
			errText = fmt.Sprintf("HTTP %d: not ready", httpCode)
		}
	} else if trimmed != "" {
		errText = fmt.Sprintf("HTTP %d: %s", httpCode, truncateDetail(trimmed, 80))
	}
	return status, version, detail, errText, embedded
}

func extractEmbeddedComponents(raw map[string]json.RawMessage, probePath, endpoint string) map[string]componentStatus {
	out := map[string]componentStatus{}
	applyMap := func(source map[string]json.RawMessage) {
		for key, val := range source {
			comp := canonicalComponentName(key)
			if comp == "" {
				continue
			}
			if _, exists := out[comp]; exists {
				continue
			}
			if st, ok := parseEmbeddedComponent(comp, val, probePath, endpoint); ok {
				out[comp] = st
			}
		}
	}

	for _, containerKey := range []string{"components", "services", "dependencies"} {
		if blob, ok := raw[containerKey]; ok {
			var nested map[string]json.RawMessage
			if json.Unmarshal(blob, &nested) == nil {
				applyMap(nested)
			}
		}
	}
	applyMap(raw)

	if len(out) == 0 {
		return nil
	}
	return out
}

func canonicalComponentName(key string) string {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case componentOperator:
		return componentOperator
	case componentLuxir:
		return componentLuxir
	case componentSlateDB, "slate_db", "slate-db":
		return componentSlateDB
	default:
		return ""
	}
}

func parseEmbeddedComponent(component string, raw json.RawMessage, probePath, endpoint string) (componentStatus, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return componentStatus{}, false
	}

	// Boolean shorthand: e.g. {"luxir": true}
	var boolVal bool
	if json.Unmarshal(raw, &boolVal) == nil {
		st := statusDegraded
		detail := fmt.Sprintf("via gateway %s", probePath)
		if boolVal {
			st = statusOK
		} else {
			detail = fmt.Sprintf("reported unhealthy via gateway %s", probePath)
		}
		return componentStatus{
			Component: component,
			Status:    st,
			Endpoint:  endpoint,
			Detail:    detail,
		}, true
	}

	// String shorthand: e.g. {"luxir": "ok"}
	var strVal string
	if json.Unmarshal(raw, &strVal) == nil {
		st := normalizeStatus(strVal)
		return componentStatus{
			Component: component,
			Status:    st,
			Endpoint:  endpoint,
			Detail:    fmt.Sprintf("via gateway %s (%s)", probePath, strVal),
		}, true
	}

	// Object form: {"status": "...", "healthy": bool, "ready": bool, "connected": bool, "latency_ms": N, "detail": "...", "error": "..."}
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return componentStatus{}, false
	}

	status := ""
	if rawStatus := jsonStringField(obj, "status"); rawStatus != "" {
		status = normalizeStatus(rawStatus)
	}
	for _, key := range []string{"ready", "healthy", "ok", "connected"} {
		if val, ok := jsonBoolField(obj, key); ok {
			if !val {
				if status == "" || status == statusOK {
					status = statusDegraded
				}
			} else if status == "" {
				status = statusOK
			}
		}
	}
	if status == "" {
		return componentStatus{}, false
	}

	var latencyPtr *int64
	var durPtr *time.Duration
	if ms, ok := jsonNumberField(obj, "latency_ms"); ok && ms >= 0 {
		msInt := int64(ms)
		latencyPtr = &msInt
		dur := time.Duration(ms * float64(time.Millisecond))
		durPtr = &dur
	}

	detail := firstNonEmptyString(
		jsonStringField(obj, "detail"),
		jsonStringField(obj, "message"),
		jsonStringField(obj, "state"),
	)
	errText := firstNonEmptyString(
		jsonStringField(obj, "error"),
		jsonStringField(obj, "last_error"),
	)
	if detail == "" {
		if rawStatus := jsonStringField(obj, "status"); rawStatus != "" && status != statusOK {
			detail = fmt.Sprintf("via gateway %s (%s)", probePath, rawStatus)
		} else {
			detail = fmt.Sprintf("via gateway %s", probePath)
		}
	}
	if compEndpoint := jsonStringField(obj, "endpoint"); compEndpoint != "" {
		endpoint = compEndpoint
	}

	return componentStatus{
		Component: component,
		Status:    status,
		LatencyMs: latencyPtr,
		Endpoint:  endpoint,
		Detail:    detail,
		Error:     errText,
		duration:  durPtr,
	}, true
}

func normalizeStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "ok", "healthy", "ready", "pass", "passing", "up":
		return statusOK
	case "unreachable", "timeout", "timed_out", "offline":
		return statusUnreachable
	case "not configured", "not_configured", "unconfigured", "disabled", "none", "absent":
		return statusNotConfigured
	default:
		return statusDegraded
	}
}

func emitStatusReport(out io.Writer, format string, report statusReport) error {
	switch format {
	case output.JSON:
		return output.WriteJSON(out, report)
	case output.Names:
		for _, c := range report.Components {
			fmt.Fprintln(out, c.Component)
		}
		return nil
	default:
		rows := make([][]string, 0, len(report.Components))
		for _, c := range report.Components {
			rows = append(rows, []string{
				c.Component,
				c.Status,
				formatLatency(c.duration, c.LatencyMs),
				formatDetail(c.Detail, c.Error),
			})
		}
		return output.WriteTable(out, []string{"COMPONENT", "STATUS", "LATENCY", "DETAIL"}, rows)
	}
}

func unhealthyStatusMessage(report statusReport) string {
	var failed []string
	for _, c := range report.Components {
		if c.Status == statusDegraded || c.Status == statusUnreachable || (c.Component == componentGateway && c.Status != statusOK) {
			failed = append(failed, fmt.Sprintf("%s (%s)", c.Component, c.Status))
		}
	}
	return "unhealthy components: " + strings.Join(failed, ", ")
}

func formatLatency(dur *time.Duration, ms *int64) string {
	if dur != nil {
		d := *dur
		switch {
		case d < time.Millisecond:
			return "<1ms"
		case d < time.Second:
			return fmt.Sprintf("%dms", d.Milliseconds())
		default:
			return fmt.Sprintf("%.2fs", d.Seconds())
		}
	}
	if ms != nil {
		if *ms >= 1000 {
			return fmt.Sprintf("%.2fs", float64(*ms)/1000.0)
		}
		return fmt.Sprintf("%dms", *ms)
	}
	return "-"
}

func formatDetail(detail, errText string) string {
	switch {
	case detail != "" && errText != "" && !strings.Contains(errText, detail) && !strings.Contains(detail, errText):
		return detail + ": " + errText
	case errText != "":
		return errText
	case detail != "":
		return detail
	default:
		return "-"
	}
}

func formatProbeError(err error, timeout time.Duration) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Sprintf("timed out after %s", timeout)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return fmt.Sprintf("timed out after %s", timeout)
	}
	return err.Error()
}

func durationMsPtr(d time.Duration) *int64 {
	ms := d.Milliseconds()
	return &ms
}

func hasCustomPath(rawURL string) bool {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	return parsed.Path != "" && parsed.Path != "/"
}

func joinProbeURL(baseURL, path string) string {
	if path == "" {
		return baseURL
	}
	return strings.TrimRight(baseURL, "/") + path
}

func pathOf(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Path == "" {
		return "/"
	}
	return parsed.Path
}

func isHTTPURL(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

func jsonStringField(m map[string]json.RawMessage, key string) string {
	raw, ok := m[key]
	if !ok {
		return ""
	}
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return ""
	}
	return strings.TrimSpace(value)
}

func jsonBoolField(m map[string]json.RawMessage, key string) (bool, bool) {
	raw, ok := m[key]
	if !ok {
		return false, false
	}
	var value bool
	if json.Unmarshal(raw, &value) != nil {
		return false, false
	}
	return value, true
}

func jsonNumberField(m map[string]json.RawMessage, key string) (float64, bool) {
	raw, ok := m[key]
	if !ok {
		return 0, false
	}
	var value float64
	if json.Unmarshal(raw, &value) != nil {
		return 0, false
	}
	return value, true
}

func firstNonEmptyString(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func truncateDetail(s string, maxLen int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}
