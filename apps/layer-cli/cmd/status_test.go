package cmd

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStatusAllHealthyExplicitEndpoints(t *testing.T) {
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ready" {
			t.Errorf("unexpected gateway path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"status":"ok","version":"0.9.1","aerospike":{"connected":false,"generation":0},"cache_state":[]}`)
	}))
	defer gw.Close()

	op := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			t.Errorf("unexpected operator path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fmt.Fprint(w, "ok")
	}))
	defer op.Close()

	luxir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			t.Errorf("unexpected luxir path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"status":"ok"}`)
	}))
	defer luxir.Close()

	slatedb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("unexpected slatedb path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"ready":true}`)
	}))
	defer slatedb.Close()

	opts := defaultTestOptions(t, "http://unused.invalid")
	opts.Env = map[string]string{}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"status",
		"--url", gw.URL,
		"--operator-url", op.URL,
		"--luxir-url", luxir.URL,
		"--slatedb-url", slatedb.URL,
	})
	if code != ExitOK {
		t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if stderr != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	for _, want := range []string{"COMPONENT", "STATUS", "LATENCY", "DETAIL", "gateway", "operator", "luxir", "slatedb", "v0.9.1 (/ready)", "/readyz", "/health", "/healthz"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("missing %q in output:\n%s", want, stdout)
		}
	}
}

func TestStatusJSONSchema(t *testing.T) {
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ready":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"status":"ok","version":"0.9.1","aerospike":{"connected":false,"generation":0},"cache_state":[]}`)
		case "/v2/vectorstores":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"vectorstores":[{"name":"luxir-default","kind":"luxir","default":true,"endpoint":{"url":"http://layer-luxir:9400","region":"aws-us-east-1"},"status":{"reachable":true}}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gw.Close()

	op := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	}))
	defer op.Close()

	for _, args := range [][]string{
		{"status", "--url", gw.URL, "--operator-url", op.URL, "--json"},
		{"status", "--url", gw.URL, "--operator-url", op.URL, "-o", "json"},
	} {
		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{}
		stdout, stderr, code := runCLIWithOptions(t, opts, args)
		if code != ExitOK {
			t.Fatalf("args=%v code=%d stderr=%s", args, code, stderr)
		}

		var raw map[string]json.RawMessage
		if err := json.Unmarshal([]byte(stdout), &raw); err != nil {
			t.Fatalf("invalid json: %v\n%s", err, stdout)
		}
		for _, field := range []string{"healthy", "checked_at", "gateway_url", "components"} {
			if _, ok := raw[field]; !ok {
				t.Fatalf("missing top-level field %q in %s", field, stdout)
			}
		}

		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatalf("decode statusReport: %v", err)
		}
		if !report.Healthy {
			t.Fatalf("expected healthy=true, got %+v", report)
		}
		if report.GatewayURL != gw.URL {
			t.Fatalf("gateway_url=%q want %q", report.GatewayURL, gw.URL)
		}
		if _, err := time.Parse(time.RFC3339, report.CheckedAt); err != nil {
			t.Fatalf("checked_at not RFC3339: %q (%v)", report.CheckedAt, err)
		}
		if len(report.Components) != 4 {
			t.Fatalf("expected 4 components, got %d", len(report.Components))
		}

		wantOrder := []struct {
			name       string
			status     string
			hasLatency bool
		}{
			{componentGateway, statusOK, true},
			{componentOperator, statusOK, true},
			{componentLuxir, statusOK, true},
			{componentSlateDB, statusNotConfigured, false},
		}
		for i, want := range wantOrder {
			got := report.Components[i]
			if got.Component != want.name || got.Status != want.status {
				t.Fatalf("component[%d]=%+v want name=%s status=%s", i, got, want.name, want.status)
			}
			if (got.LatencyMs != nil) != want.hasLatency {
				t.Fatalf("component %s latency_ms=%v want hasLatency=%v", got.Component, got.LatencyMs, want.hasLatency)
			}
			if got.Error != "" {
				t.Fatalf("component %s unexpected error=%q", got.Component, got.Error)
			}
		}
	}
}

func TestStatusGatewayEmbeddedComponents(t *testing.T) {
	t.Run("all healthy via embedded components", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{
				"status": "ok",
				"version": "0.10.0",
				"components": {
					"operator": {"status": "ok", "latency_ms": 4, "detail": "reconciling"},
					"luxir": {"status": "ok", "latency_ms": 3, "detail": "12 collections"},
					"slatedb": {"status": "ok", "latency_ms": 5, "state": "Writer"}
				}
			}`)
		}))
		defer gw.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{"LAYER_GATEWAY_URL": gw.URL}
		stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "--json"})
		if code != ExitOK {
			t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout, stderr)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		if !report.Healthy {
			t.Fatalf("expected healthy report: %+v", report)
		}
		for _, comp := range report.Components {
			if comp.Status != statusOK {
				t.Fatalf("expected %s ok, got %+v", comp.Component, comp)
			}
		}
		if report.Components[2].Detail != "12 collections" || report.Components[3].Detail != "Writer" {
			t.Fatalf("unexpected details: %+v", report.Components)
		}
	})

	t.Run("partial degradation with SlateDB unhealthy", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{
				"status": "ok",
				"version": "0.10.0",
				"luxir": {"status": "ok", "detail": "ready"},
				"slatedb": {"ready": false, "error": "object store bridge disconnected"}
			}`)
		}))
		defer gw.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{}
		stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "--url", gw.URL, "--json"})
		if code != ExitFailed {
			t.Fatalf("code=%d want %d stdout=%s stderr=%s", code, ExitFailed, stdout, stderr)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatalf("stdout must still be valid JSON on failure: %v\n%s", err, stdout)
		}
		if report.Healthy {
			t.Fatalf("expected healthy=false: %+v", report)
		}
		byName := mapByComponent(report.Components)
		if byName[componentGateway].Status != statusOK {
			t.Fatalf("gateway=%+v", byName[componentGateway])
		}
		if byName[componentLuxir].Status != statusOK {
			t.Fatalf("luxir=%+v", byName[componentLuxir])
		}
		if byName[componentSlateDB].Status != statusDegraded || !strings.Contains(byName[componentSlateDB].Error, "disconnected") {
			t.Fatalf("slatedb=%+v", byName[componentSlateDB])
		}
		if byName[componentOperator].Status != statusNotConfigured {
			t.Fatalf("operator=%+v", byName[componentOperator])
		}
		if !strings.Contains(stderr, "slatedb (degraded)") {
			t.Fatalf("expected stderr to mention slatedb (degraded), got %q", stderr)
		}
	})
}

func TestStatusPartialDegradationDirectProbes(t *testing.T) {
	t.Run("Luxir returns 503", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"status":"ok","version":"0.9.1"}`)
		}))
		defer gw.Close()

		luxir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"status":"unhealthy","error":"index lock held"}`)
		}))
		defer luxir.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{}
		stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "--url", gw.URL, "--luxir-url", luxir.URL, "--json"})
		if code != ExitFailed {
			t.Fatalf("code=%d want %d stdout=%s stderr=%s", code, ExitFailed, stdout, stderr)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		byName := mapByComponent(report.Components)
		if byName[componentGateway].Status != statusOK {
			t.Fatalf("gateway=%+v", byName[componentGateway])
		}
		if byName[componentLuxir].Status != statusDegraded || !strings.Contains(byName[componentLuxir].Error, "index lock held") {
			t.Fatalf("luxir=%+v", byName[componentLuxir])
		}
		if !strings.Contains(stderr, "luxir (degraded)") {
			t.Fatalf("stderr=%q", stderr)
		}
	})

	t.Run("SlateDB returns 503 ready=false", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"status":"ok","version":"0.9.1"}`)
		}))
		defer gw.Close()

		slatedb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"ready":false}`)
		}))
		defer slatedb.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{}
		stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "--url", gw.URL, "--slatedb-url", slatedb.URL, "--json"})
		if code != ExitFailed {
			t.Fatalf("code=%d want %d stderr=%s", code, ExitFailed, stderr)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		byName := mapByComponent(report.Components)
		if byName[componentSlateDB].Status != statusDegraded {
			t.Fatalf("slatedb=%+v", byName[componentSlateDB])
		}
	})

	t.Run("gateway /ready store_unavailable marks gateway degraded and Luxir unreachable", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/ready":
				w.WriteHeader(http.StatusServiceUnavailable)
				fmt.Fprint(w, `{"status":"store_unavailable"}`)
			case "/health":
				fmt.Fprint(w, `{"status":"ok","version":"0.9.1"}`)
			case "/v2/vectorstores":
				if r.Header.Get("Authorization") != "Bearer gw-secret" {
					t.Errorf("expected bearer auth on /v2/vectorstores, got %q", r.Header.Get("Authorization"))
				}
				fmt.Fprint(w, `{"vectorstores":[{"name":"luxir-default","kind":"luxir","default":true,"endpoint":{"url":"http://layer-luxir:9400"},"status":{"reachable":true}}]}`)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer gw.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{
			"LAYER_GATEWAY_URL":     gw.URL,
			"LAYER_GATEWAY_API_KEY": "gw-secret",
		}
		stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "--json"})
		if code != ExitFailed {
			t.Fatalf("code=%d want %d stderr=%s", code, ExitFailed, stderr)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		byName := mapByComponent(report.Components)
		if byName[componentGateway].Status != statusDegraded || !strings.Contains(byName[componentGateway].Detail, "v0.9.1") {
			t.Fatalf("gateway=%+v", byName[componentGateway])
		}
		if byName[componentLuxir].Status != statusUnreachable {
			t.Fatalf("luxir=%+v", byName[componentLuxir])
		}
	})

	t.Run("gateway draining returns degraded", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, `{"status":"draining","version":"0.9.1"}`)
		}))
		defer gw.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{}
		stdout, _, code := runCLIWithOptions(t, opts, []string{"status", "--url", gw.URL, "--json"})
		if code != ExitFailed {
			t.Fatalf("code=%d want %d", code, ExitFailed)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		if report.Components[0].Status != statusDegraded || !strings.Contains(report.Components[0].Detail, "draining") {
			t.Fatalf("gateway=%+v", report.Components[0])
		}
	})
}

func TestStatusUnreachableAndTimeout(t *testing.T) {
	t.Run("unreachable gateway", func(t *testing.T) {
		closedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		closedURL := closedServer.URL
		closedServer.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{}
		stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "--url", closedURL, "--json"})
		if code != ExitFailed {
			t.Fatalf("code=%d want %d stderr=%s", code, ExitFailed, stderr)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		if report.Healthy {
			t.Fatalf("expected healthy=false")
		}
		byName := mapByComponent(report.Components)
		if byName[componentGateway].Status != statusUnreachable || byName[componentGateway].Error == "" {
			t.Fatalf("gateway=%+v", byName[componentGateway])
		}
		if !strings.Contains(stderr, "gateway (unreachable)") {
			t.Fatalf("stderr=%q", stderr)
		}
	})

	t.Run("component probe timeout", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"status":"ok","version":"0.9.1"}`)
		}))
		defer gw.Close()

		slowLuxir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer slowLuxir.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{}
		start := time.Now()
		stdout, stderr, code := runCLIWithOptions(t, opts, []string{
			"status",
			"--url", gw.URL,
			"--luxir-url", slowLuxir.URL,
			"--timeout", "80ms",
			"--json",
		})
		elapsed := time.Since(start)
		if code != ExitFailed {
			t.Fatalf("code=%d want %d stderr=%s", code, ExitFailed, stderr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("timeout took too long: %s", elapsed)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		byName := mapByComponent(report.Components)
		if byName[componentLuxir].Status != statusUnreachable || !strings.Contains(byName[componentLuxir].Error, "timed out") {
			t.Fatalf("luxir=%+v", byName[componentLuxir])
		}
	})
}

func TestStatusFallbackPathsAndStandaloneModes(t *testing.T) {
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ready":
			w.WriteHeader(http.StatusNotFound)
		case "/health":
			fmt.Fprint(w, `{"status":"ok","version":"0.9.0"}`)
		case "/v2/vectorstores":
			fmt.Fprint(w, `{"vectorstores":[{"name":"tpuf","kind":"turbopuffer","default":true,"endpoint":{"url":"https://api.turbopuffer.com"}}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gw.Close()

	op := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path == "/healthz" {
			fmt.Fprint(w, "ok")
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer op.Close()

	// Non-HTTP LAYER_SLATEDB_URL (s3://...) must not be probed as HTTP.
	opts := defaultTestOptions(t, "http://unused.invalid")
	opts.Env = map[string]string{
		"LAYER_OPERATOR_URL": op.URL,
		"LAYER_SLATEDB_URL":  "s3://slate/slate",
	}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "--url", gw.URL, "--json"})
	if code != ExitOK {
		t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	var report statusReport
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatal(err)
	}
	byName := mapByComponent(report.Components)
	if byName[componentGateway].Status != statusOK || byName[componentGateway].Detail != "v0.9.0 (/health)" {
		t.Fatalf("gateway=%+v", byName[componentGateway])
	}
	if byName[componentOperator].Status != statusOK || byName[componentOperator].Detail != "/healthz" {
		t.Fatalf("operator=%+v", byName[componentOperator])
	}
	if byName[componentLuxir].Status != statusNotConfigured || !strings.Contains(byName[componentLuxir].Detail, "turbopuffer") {
		t.Fatalf("luxir=%+v", byName[componentLuxir])
	}
	if byName[componentSlateDB].Status != statusNotConfigured {
		t.Fatalf("slatedb=%+v", byName[componentSlateDB])
	}
}

func TestStatusKubernetesDiscovery(t *testing.T) {
	writeKubeconfig := func(t *testing.T, serverURL string) string {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, "config")
		content := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: %s
    insecure-skip-tls-verify: true
contexts:
- name: test
  context:
    cluster: test
    user: test
    namespace: layer
current-context: test
users:
- name: test
  user:
    token: test-kube-token
`, serverURL)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("discovers and probes pods in namespace", func(t *testing.T) {
		k8s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer test-kube-token" {
				t.Errorf("missing kube bearer token: %q", r.Header.Get("Authorization"))
			}
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/api/v1/namespaces/layer/pods":
				switch r.URL.Query().Get("labelSelector") {
				case "app.kubernetes.io/component=gateway":
					fmt.Fprint(w, readyPodListJSON("layer-gateway-0", 8080))
				case "app.kubernetes.io/component=operator":
					fmt.Fprint(w, readyPodListJSON("layer-operator-abc", 8082))
				case "app.kubernetes.io/component=luxir":
					fmt.Fprint(w, readyPodListJSON("layer-luxir-0", 9400))
				case "app.kubernetes.io/component=slatedb":
					fmt.Fprint(w, `{"items":[]}`)
				default:
					t.Errorf("unexpected labelSelector: %s", r.URL.RawQuery)
					w.WriteHeader(http.StatusBadRequest)
				}
			case r.URL.Path == "/api/v1/namespaces/layer/pods/http:layer-gateway-0:8080/proxy/ready":
				fmt.Fprint(w, `{"status":"ok","version":"0.9.1"}`)
			case r.URL.Path == "/api/v1/namespaces/layer/pods/http:layer-operator-abc:8082/proxy/readyz":
				fmt.Fprint(w, "ok")
			case r.URL.Path == "/api/v1/namespaces/layer/pods/http:layer-luxir-0:9400/proxy/health":
				fmt.Fprint(w, `{"status":"ok"}`)
			default:
				t.Errorf("unexpected k8s request: %s %s", r.Method, r.URL.String())
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer k8s.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{"KUBECONFIG": writeKubeconfig(t, k8s.URL)}
		stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "--namespace", "layer", "--json"})
		if code != ExitOK {
			t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout, stderr)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		if !report.Healthy || report.Namespace != "layer" {
			t.Fatalf("unexpected report: %+v", report)
		}
		byName := mapByComponent(report.Components)
		if byName[componentGateway].Status != statusOK || !strings.Contains(byName[componentGateway].Detail, "v0.9.1") {
			t.Fatalf("gateway=%+v", byName[componentGateway])
		}
		if byName[componentOperator].Status != statusOK || !strings.Contains(byName[componentOperator].Detail, "layer-operator-abc") {
			t.Fatalf("operator=%+v", byName[componentOperator])
		}
		if byName[componentLuxir].Status != statusOK || !strings.Contains(byName[componentLuxir].Detail, "layer-luxir-0") {
			t.Fatalf("luxir=%+v", byName[componentLuxir])
		}
		if byName[componentSlateDB].Status != statusNotConfigured {
			t.Fatalf("slatedb=%+v", byName[componentSlateDB])
		}
	})

	t.Run("unready operator pod reports degraded and proxy 403 falls back to pod readiness", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"status":"ok","version":"0.9.1"}`)
		}))
		defer gw.Close()

		k8s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/api/v1/namespaces/prod/pods":
				switch r.URL.Query().Get("labelSelector") {
				case "app.kubernetes.io/component=operator":
					fmt.Fprint(w, `{"items":[{"metadata":{"name":"layer-operator-bad"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"False"}],"containerStatuses":[{"state":{"waiting":{"reason":"CrashLoopBackOff"}}}]}}]}`)
				case "app.kubernetes.io/component=luxir":
					fmt.Fprint(w, readyPodListJSON("layer-luxir-0", 9400))
				case "app.kubernetes.io/component=slatedb":
					fmt.Fprint(w, `{"items":[]}`)
				}
			case r.URL.Path == "/api/v1/namespaces/prod/pods/http:layer-luxir-0:9400/proxy/health":
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, `{"message":"pods/proxy forbidden"}`)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer k8s.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{"KUBECONFIG": writeKubeconfig(t, k8s.URL)}
		stdout, _, code := runCLIWithOptions(t, opts, []string{"status", "--url", gw.URL, "--namespace", "prod", "--json"})
		if code != ExitFailed {
			t.Fatalf("code=%d want %d stdout=%s", code, ExitFailed, stdout)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		byName := mapByComponent(report.Components)
		if byName[componentOperator].Status != statusDegraded || !strings.Contains(byName[componentOperator].Detail, "CrashLoopBackOff") {
			t.Fatalf("operator=%+v", byName[componentOperator])
		}
		if byName[componentLuxir].Status != statusOK {
			t.Fatalf("luxir should fall back to pod readiness on 403, got %+v", byName[componentLuxir])
		}
	})

	t.Run("explicit --namespace without kubeconfig reports unreachable", func(t *testing.T) {
		gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"status":"ok","version":"0.9.1"}`)
		}))
		defer gw.Close()

		opts := defaultTestOptions(t, "http://unused.invalid")
		opts.Env = map[string]string{}
		stdout, _, code := runCLIWithOptions(t, opts, []string{"status", "--url", gw.URL, "--namespace", "layer", "--json"})
		if code != ExitFailed {
			t.Fatalf("code=%d want %d stdout=%s", code, ExitFailed, stdout)
		}
		var report statusReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatal(err)
		}
		byName := mapByComponent(report.Components)
		if byName[componentOperator].Status != statusUnreachable {
			t.Fatalf("operator=%+v", byName[componentOperator])
		}
	})
}

func TestStatusFlagValidationAndOutputModes(t *testing.T) {
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"ok","version":"0.9.1"}`)
	}))
	defer gw.Close()

	for _, args := range [][]string{
		{"status", "--timeout", "0s"},
		{"status", "--timeout", "-1s"},
		{"status", "--json", "-o", "table"},
	} {
		_, stderr, code := runTestCLI(t, gw.URL, args)
		if code != ExitUsage {
			t.Fatalf("args=%v code=%d want %d stderr=%s", args, code, ExitUsage, stderr)
		}
	}

	opts := defaultTestOptions(t, gw.URL)
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{"status", "-o", "names"})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	wantNames := "gateway\noperator\nluxir\nslatedb\n"
	if stdout != wantNames {
		t.Fatalf("names=%q want %q", stdout, wantNames)
	}

	helpOut, _, code := runTestCLI(t, "http://unused.invalid", []string{"--help"})
	if code != ExitOK || !strings.Contains(helpOut, "status") {
		t.Fatalf("help missing status command: code=%d out=%s", code, helpOut)
	}
}

func readyPodListJSON(name string, port int) string {
	return fmt.Sprintf(`{"items":[{"metadata":{"name":%q},"spec":{"containers":[{"ports":[{"name":"http","containerPort":%d}]}]},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}]}`, name, port)
}

func mapByComponent(items []componentStatus) map[string]componentStatus {
	out := make(map[string]componentStatus, len(items))
	for _, item := range items {
		out[item.Component] = item
	}
	return out
}
