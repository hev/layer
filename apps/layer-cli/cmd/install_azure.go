package cmd

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
	"sigs.k8s.io/yaml"
)

func (app App) runInstallAzure(cmd *cobra.Command, source string, opts installOptions, profile installProfile) error {
	if opts.nodeType == "" {
		opts.nodeType = profile.azureNvmeVMSize
	}

	printInstallPlanAzure(cmd.ErrOrStderr(), source, opts, profile)
	if opts.dryRun {
		printInstallDryRunAzure(cmd.OutOrStdout(), source, opts, profile)
		return nil
	}
	if !opts.assumeYes {
		interactive := app.opts.StdinIsTerminal && app.opts.StdoutIsTerminal
		if !interactive {
			return cliError{message: "refusing to provision without confirmation; pass --yes for non-interactive installs", code: ExitUsage}
		}
		reader := bufio.NewReader(app.opts.Stdin)
		answer, err := promptLineW(cmd.ErrOrStderr(), reader, "Proceed? This provisions Azure resources that cost money [y/N]: ")
		if err != nil {
			return err
		}
		if answer = strings.ToLower(strings.TrimSpace(answer)); answer != "y" && answer != "yes" {
			return cliError{message: "install aborted", code: ExitFailed}
		}
	}
	return app.executeInstallAzure(cmd, source, opts, profile)
}

func printInstallPlanAzure(w io.Writer, source string, opts installOptions, profile installProfile) {
	fmt.Fprintln(w, "\nInstall plan (Azure)")
	fmt.Fprintf(w, "  Source checkout   %s\n", source)
	fmt.Fprintf(w, "  Cloud             azure\n")
	fmt.Fprintf(w, "  Install profile   %s (%s)\n", profile.name, profile.overlay)
	fmt.Fprintf(w, "  Subscription      %s\n", orLabel(opts.subscription, "(from az account)"))
	fmt.Fprintf(w, "  Resource group    %s\n", opts.resourceGroup)
	fmt.Fprintf(w, "  Region            %s\n", opts.region)
	fmt.Fprintf(w, "  Cluster           %s\n", opts.clusterName)
	fmt.Fprintf(w, "  Namespace         %s\n", opts.namespace)
	fmt.Fprintf(w, "  Helm release      %s\n", opts.helmRelease)
	fmt.Fprintf(w, "  NVMe pool VM      %s\n", opts.nodeType)
	fmt.Fprintf(w, "  Layer version     %s\n", opts.layerVersion)
	fmt.Fprintf(w, "  License token     %s\n", orLabel(maskSecret(opts.licenseToken), "(none)"))
	fmt.Fprintf(w, "  Terraform         %s\n\n", installStageLabel(opts.skipTerraform))
}

func printInstallDryRunAzure(w io.Writer, source string, opts installOptions, profile installProfile) {
	tfDir := filepath.Join(source, "infra", "terraform", "azure")
	chartDir := filepath.Join(source, "infra", "helm", "layer")
	crdPath := filepath.Join(source, "infra", "helm", "layer", "crds", "hevlayer.com_crds.yaml")
	fmt.Fprintln(w, "dry run — resolved commands (azure):")
	if !opts.skipTerraform {
		fmt.Fprintf(w, "  terraform -chdir=%s init -input=false\n", tfDir)
		fmt.Fprintf(w, "  terraform -chdir=%s apply -auto-approve -input=false -var resource_group_name=%s -var name=%s -var nvme_pool_vm_size=%s -var layer_namespace=%s\n", tfDir, opts.resourceGroup, opts.clusterName, opts.nodeType, opts.namespace)
	}
	fmt.Fprintf(w, "  az aks get-credentials -g %s -n <terraform:cluster_name> --overwrite-existing\n", opts.resourceGroup)
	fmt.Fprintf(w, "  helm upgrade --install cert-manager oci://quay.io/jetstack/charts/cert-manager --version v1.21.3 -n cert-manager --create-namespace --set crds.enabled=true --wait --server-side=false\n")
	fmt.Fprintf(w, "  kubectl patch nginxingresscontroller default --type merge -p <scaling-patch>\n")
	fmt.Fprintf(w, "  kubectl apply -f - (letsencrypt ClusterIssuer)\n")
	fmt.Fprintf(w, "  kubectl apply -f - (namespace %s with Helm ownership)\n", opts.namespace)
	fmt.Fprintf(w, "  kubectl apply --server-side --field-manager=layer-crds --force-conflicts -f %s\n", crdPath)
	fmt.Fprintf(w, "  kubectl wait --for=condition=Established crd/vectorstores.hevlayer.com --timeout=60s\n")
	fmt.Fprintf(w, "  kubectl -n %s create secret generic layer-azure-gateway-auth (if absent)\n", opts.namespace)
	if opts.licenseToken != "" {
		fmt.Fprintf(w, "  kubectl -n %s apply -f - (hevlayer-license secret)\n", opts.namespace)
	}
	fmt.Fprintf(w, "  helm upgrade --install %s %s --namespace %s -f %s -f <generated-values.yaml> --reset-values --server-side=false\n", opts.helmRelease, chartDir, opts.namespace, profile.overlay)
	fmt.Fprintf(w, "  kubectl -n %s rollout status statefulset --selector app.kubernetes.io/instance=%s,app.kubernetes.io/component=gateway --timeout=10m\n", opts.namespace, opts.helmRelease)
}

func (app App) executeInstallAzure(cmd *cobra.Command, source string, opts installOptions, profile installProfile) error {
	prereqs := []string{"az", "kubectl", "helm"}
	if !opts.skipTerraform {
		prereqs = append(prereqs, "terraform")
	}
	if err := requireCommands(prereqs...); err != nil {
		return err
	}

	ctx := cmd.Context()
	stdout := cmd.OutOrStdout()
	stderr := cmd.ErrOrStderr()
	env := azureInstallEnvironment(app.opts.Env, opts)

	if opts.subscription == "" {
		sub, err := captureExternal(ctx, source, env, stderr, "az", "account", "show", "--query", "id", "-o", "tsv")
		if err != nil {
			return cliError{message: "could not detect Azure subscription: pass --subscription or set AZURE_SUBSCRIPTION_ID", code: ExitUsage}
		}
		opts.subscription = strings.TrimSpace(sub)
		if opts.subscription == "" {
			return cliError{message: "could not detect Azure subscription: pass --subscription or set AZURE_SUBSCRIPTION_ID", code: ExitUsage}
		}
	}

	tfDir := filepath.Join(source, "infra", "terraform", "azure")
	if !opts.skipTerraform {
		fmt.Fprintf(stderr, "\n==> Provisioning Azure resources (terraform apply in %s)\n", tfDir)
		if err := runExternal(ctx, source, env, stdout, stderr, "terraform", "-chdir="+tfDir, "init", "-input=false"); err != nil {
			return err
		}
		args := azureTerraformArgs("apply", opts, true)
		if err := runExternal(ctx, source, env, stdout, stderr, "terraform", append([]string{"-chdir=" + tfDir}, args...)...); err != nil {
			return err
		}
	}

	fmt.Fprintln(stderr, "\n==> Reading Terraform outputs")
	outputs := map[string]string{}
	for _, key := range []string{"cluster_name", "resource_group_name", "storage_account_name", "object_store_url"} {
		value, err := captureExternal(ctx, source, env, stderr, "terraform", "-chdir="+tfDir, "output", "-raw", key)
		if err != nil {
			return fmt.Errorf("read Terraform output %s: %w", key, err)
		}
		outputs[key] = strings.TrimSpace(value)
	}
	idsJSON, err := captureExternal(ctx, source, env, stderr, "terraform", "-chdir="+tfDir, "output", "-json", "workload_identity_client_ids")
	if err != nil {
		return fmt.Errorf("read Terraform output workload_identity_client_ids: %w", err)
	}
	var ids map[string]string
	if err := json.Unmarshal([]byte(strings.TrimSpace(idsJSON)), &ids); err != nil {
		return fmt.Errorf("parse workload_identity_client_ids: %w", err)
	}

	fmt.Fprintf(stderr, "\n==> Getting AKS credentials for %s\n", outputs["cluster_name"])
	if err := runExternal(ctx, source, env, stdout, stderr, "az", "aks", "get-credentials", "-g", outputs["resource_group_name"], "-n", outputs["cluster_name"], "--overwrite-existing"); err != nil {
		return err
	}

	fmt.Fprintln(stderr, "\n==> Installing cert-manager")
	if err := runExternal(ctx, source, env, stdout, stderr, "helm", "upgrade", "--install", "cert-manager", "oci://quay.io/jetstack/charts/cert-manager", "--version", "v1.21.3", "-n", "cert-manager", "--create-namespace", "--set", "crds.enabled=true", "--wait", "--server-side=false"); err != nil {
		return err
	}

	fmt.Fprintln(stderr, "\n==> Patching app-routing nginx scaling")
	if err := runExternal(ctx, source, env, stdout, stderr, "kubectl", "patch", "nginxingresscontroller", "default", "--type", "merge", "-p", `{"spec":{"scaling":{"minReplicas":1,"maxReplicas":2}}}`); err != nil {
		return err
	}

	fmt.Fprintln(stderr, "\n==> Creating letsencrypt ClusterIssuer")
	clusterIssuerYAML := `apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata:
  name: letsencrypt
spec:
  acme:
    server: https://acme-v02.api.letsencrypt.org/directory
    privateKeySecretRef:
      name: letsencrypt-account
    solvers:
      - http01:
          ingress:
            ingressClassName: webapprouting.kubernetes.azure.com`
	if err := runExternalStdin(ctx, source, env, strings.NewReader(clusterIssuerYAML), stdout, stderr, "kubectl", "apply", "-f", "-"); err != nil {
		return err
	}

	fmt.Fprintf(stderr, "\n==> Creating namespace %s with Helm ownership\n", opts.namespace)
	nsYAML := fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: %s
  labels:
    app.kubernetes.io/managed-by: Helm
  annotations:
    meta.helm.sh/release-name: %s
    meta.helm.sh/release-namespace: %s`, opts.namespace, opts.helmRelease, opts.namespace)
	if err := runExternalStdin(ctx, source, env, strings.NewReader(nsYAML), stdout, stderr, "kubectl", "apply", "-f", "-"); err != nil {
		return err
	}

	fmt.Fprintln(stderr, "\n==> Applying CRDs")
	crdPath := filepath.Join(source, "infra", "helm", "layer", "crds", "hevlayer.com_crds.yaml")
	if err := runExternal(ctx, source, env, stdout, stderr, "kubectl", "apply", "--server-side", "--field-manager=layer-crds", "--force-conflicts", "-f", crdPath); err != nil {
		return err
	}
	if err := runExternal(ctx, source, env, stdout, stderr, "kubectl", "wait", "--for=condition=Established", "crd/vectorstores.hevlayer.com", "--timeout=60s"); err != nil {
		return err
	}

	fmt.Fprintln(stderr, "\n==> Ensuring gateway auth secret")
	existingSecret, _ := captureExternal(ctx, source, env, stderr, "kubectl", "-n", opts.namespace, "get", "secret", "layer-azure-gateway-auth", "--ignore-not-found", "-o", "name")
	if strings.TrimSpace(existingSecret) == "" {
		bearer, err := randomPassword()
		if err != nil {
			return fmt.Errorf("generate gateway auth bearer: %w", err)
		}
		bearerFile, err := os.CreateTemp("", "layer-bearer-*")
		if err != nil {
			return err
		}
		bearerPath := bearerFile.Name()
		defer os.Remove(bearerPath)
		if _, err := bearerFile.WriteString(bearer); err != nil {
			bearerFile.Close()
			return err
		}
		if err := bearerFile.Close(); err != nil {
			return err
		}
		if err := runExternal(ctx, source, env, stdout, stderr, "kubectl", "-n", opts.namespace, "create", "secret", "generic", "layer-azure-gateway-auth", "--from-file=bearer="+bearerPath); err != nil {
			return err
		}
	}

	if opts.licenseToken != "" {
		fmt.Fprintln(stderr, "\n==> Creating license secret")
		licenseYAML := fmt.Sprintf("apiVersion: v1\nkind: Secret\nmetadata:\n  name: hevlayer-license\n  namespace: %s\ntype: Opaque\nstringData:\n  license: \"%s\"\n", opts.namespace, opts.licenseToken)
		if err := runExternalStdin(ctx, source, env, strings.NewReader(licenseYAML), stdout, stderr, "kubectl", "apply", "-f", "-"); err != nil {
			return err
		}
	}

	password := opts.dashboardPassword
	generatedPassword := false
	if password == "" {
		var err error
		password, err = randomPassword()
		if err != nil {
			return fmt.Errorf("generate dashboard password: %w", err)
		}
		generatedPassword = true
	}

	values, err := renderInstallValuesAzure(opts, password, outputs, ids)
	if err != nil {
		return err
	}
	valuesFile, err := os.CreateTemp("", "layer-values-azure-*.yaml")
	if err != nil {
		return err
	}
	valuesPath := valuesFile.Name()
	defer os.Remove(valuesPath)
	if _, err := valuesFile.Write(values); err != nil {
		valuesFile.Close()
		return err
	}
	if err := valuesFile.Close(); err != nil {
		return err
	}

	fmt.Fprintln(stderr, "\n==> Installing the Layer Helm release")
	chartDir := filepath.Join(source, "infra", "helm", "layer")
	if err := runExternal(ctx, source, env, stdout, stderr, "helm", "upgrade", "--install", opts.helmRelease, chartDir, "--namespace", opts.namespace, "-f", profile.overlay, "-f", valuesPath, "--reset-values", "--server-side=false"); err != nil {
		return err
	}

	fmt.Fprintln(stderr, "\n==> Waiting for the gateway to become ready")
	selector := "app.kubernetes.io/instance=" + opts.helmRelease + ",app.kubernetes.io/component=gateway"
	if err := runExternal(ctx, source, env, stdout, stderr, "kubectl", "-n", opts.namespace, "rollout", "status", "statefulset", "--selector", selector, "--timeout=10m"); err != nil {
		return err
	}

	fmt.Fprintln(stderr, "\n==> Done. Next steps: https://hevlayer.com/docs/quickstart/")
	if generatedPassword {
		fmt.Fprintf(stderr, "\n==> Dashboard credentials: %s / %s\n", opts.dashboardUser, password)
	}
	return runExternal(ctx, source, env, stdout, stderr, "kubectl", "-n", opts.namespace, "get", "pods")
}

func azureTerraformArgs(action string, opts installOptions, autoApprove bool) []string {
	args := []string{action}
	if autoApprove {
		args = append(args, "-auto-approve")
	}
	args = append(args, "-input=false",
		"-var", "resource_group_name="+opts.resourceGroup,
		"-var", "name="+opts.clusterName,
		"-var", "nvme_pool_vm_size="+opts.nodeType,
		"-var", "layer_namespace="+opts.namespace,
	)
	return args
}

func azureInstallEnvironment(base map[string]string, opts installOptions) []string {
	merged := make(map[string]string, len(base)+3)
	for key, value := range base {
		merged[key] = value
	}
	if opts.subscription != "" {
		merged["ARM_SUBSCRIPTION_ID"] = opts.subscription
	}
	env := make([]string, 0, len(merged))
	for key, value := range merged {
		env = append(env, key+"="+value)
	}
	return env
}

func renderInstallValuesAzure(opts installOptions, dashboardPassword string, outputs map[string]string, ids map[string]string) ([]byte, error) {
	values := map[string]any{
		"gateway": map[string]any{
			"image": "hevlayer/layer-gateway-luxir:" + opts.layerVersion,
		},
		"operator": map[string]any{
			"enabled": true,
			"image":   "hevlayer/layer-operator:" + opts.layerVersion,
			"serviceAccount": map[string]any{
				"clientId": ids["operator"],
			},
		},
		"dashboard": map[string]any{
			"enabled": true,
			"image":   "hevlayer/layer-dashboard:" + opts.layerVersion,
			"basicAuth": map[string]any{
				"user":     opts.dashboardUser,
				"password": dashboardPassword,
			},
			"serviceAccount": map[string]any{
				"clientId": ids["dashboard"],
			},
		},
		"azure": map[string]any{
			"storageAccountName": outputs["storage_account_name"],
		},
		"objectStore": map[string]any{
			"url": outputs["object_store_url"],
		},
		"serviceAccount": map[string]any{
			"clientId": ids["gateway"],
		},
		"workerIdentity": map[string]any{
			"clientId": ids["worker"],
		},
	}
	if opts.licenseToken != "" {
		values["license"] = map[string]any{"existingSecret": "hevlayer-license"}
	}
	return yaml.Marshal(values)
}

func (app App) runAzureStatus(cmd *cobra.Command, opts installOptions) error {
	if err := requireCommands("az", "helm", "kubectl"); err != nil {
		return err
	}

	ctx := cmd.Context()
	stdout := cmd.OutOrStdout()
	stderr := cmd.ErrOrStderr()
	env := azureInstallEnvironment(app.opts.Env, opts)

	if err := runExternal(ctx, "", env, stdout, stderr, "az", "aks", "get-credentials", "-g", opts.resourceGroup, "-n", opts.clusterName, "--overwrite-existing"); err != nil {
		return err
	}

	fmt.Fprintf(stdout, "\nLayer release %s/%s (azure)\n", opts.namespace, opts.helmRelease)
	if err := runExternal(ctx, "", env, stdout, stderr, "helm", "status", opts.helmRelease, "--namespace", opts.namespace, "--show-desc"); err != nil {
		return fmt.Errorf("Layer is not installed or Helm cannot read it: %w", err)
	}

	selector := "app.kubernetes.io/instance=" + opts.helmRelease
	healthErr := runExternal(ctx, "", env, io.Discard, stderr, "kubectl", "-n", opts.namespace, "wait", "pod", "-l", selector, "--for=condition=Ready", "--timeout=5s")
	if healthErr == nil {
		fmt.Fprintln(stdout, "Health: healthy (all release pods Ready)")
	} else {
		fmt.Fprintln(stdout, "Health: unhealthy (one or more release pods are not Ready)")
	}

	fmt.Fprintln(stdout, "\nWorkload health")
	if err := runExternal(ctx, "", env, stdout, stderr, "kubectl", "-n", opts.namespace, "get", "pods", "-o", "wide"); err != nil {
		return err
	}

	return healthErr
}

func (app App) runAzureUninstall(cmd *cobra.Command, source string, opts installOptions, profile installProfile) error {
	if opts.nodeType == "" {
		opts.nodeType = profile.azureNvmeVMSize
	}
	if opts.dryRun {
		w := cmd.OutOrStdout()
		fmt.Fprintf(w, "helm uninstall %s --namespace %s --ignore-not-found\n", opts.helmRelease, opts.namespace)
		if !opts.skipTerraform {
			fmt.Fprintf(w, "terraform -chdir=%s destroy -auto-approve ...\n", filepath.Join(source, "infra", "terraform", "azure"))
		}
		return nil
	}
	if !opts.assumeYes {
		if !app.opts.StdinIsTerminal || !app.opts.StdoutIsTerminal {
			return cliError{message: "refusing to uninstall without confirmation; pass --yes for non-interactive teardown", code: ExitUsage}
		}
		answer, err := promptLineW(cmd.ErrOrStderr(), bufio.NewReader(app.opts.Stdin), "Remove the Helm release and provisioned Azure resources [y/N]: ")
		if err != nil {
			return err
		}
		if answer = strings.ToLower(strings.TrimSpace(answer)); answer != "y" && answer != "yes" {
			return cliError{message: "uninstall aborted", code: ExitFailed}
		}
	}
	return app.executeAzureUninstall(cmd, source, opts)
}

func (app App) executeAzureUninstall(cmd *cobra.Command, source string, opts installOptions) error {
	prereqs := []string{"az", "helm", "kubectl"}
	if !opts.skipTerraform {
		prereqs = append(prereqs, "terraform")
	}
	if err := requireCommands(prereqs...); err != nil {
		return err
	}

	ctx := cmd.Context()
	stdout := cmd.OutOrStdout()
	stderr := cmd.ErrOrStderr()
	env := azureInstallEnvironment(app.opts.Env, opts)

	if err := runExternal(ctx, source, env, stdout, stderr, "az", "aks", "get-credentials", "-g", opts.resourceGroup, "-n", opts.clusterName, "--overwrite-existing"); err != nil {
		return err
	}

	if err := runExternal(ctx, source, env, stdout, stderr, "helm", "uninstall", opts.helmRelease, "--namespace", opts.namespace, "--ignore-not-found", "--wait"); err != nil {
		return err
	}
	if err := runExternal(ctx, source, env, stdout, stderr, "kubectl", "delete", "namespace", opts.namespace, "--ignore-not-found", "--wait=true"); err != nil {
		return err
	}

	if opts.skipTerraform {
		fmt.Fprintln(stderr, "Layer workloads removed; Terraform-managed Azure resources retained (--skip-terraform).")
		return nil
	}
	tfDir := filepath.Join(source, "infra", "terraform", "azure")
	args := azureTerraformArgs("destroy", opts, true)
	if err := runExternal(ctx, source, env, stdout, stderr, "terraform", append([]string{"-chdir=" + tfDir}, args...)...); err != nil {
		return err
	}
	fmt.Fprintln(stderr, "Layer Helm components and Terraform-managed Azure resources removed.")
	return nil
}
