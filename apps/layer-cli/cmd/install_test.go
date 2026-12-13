package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fakeInstallSource(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{
		filepath.Join(root, "infra", "terraform"),
		filepath.Join(root, "infra", "terraform", "azure"),
		filepath.Join(root, "infra", "helm", "layer", "crds"),
		filepath.Join(root, "scripts"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, contents := range map[string]string{
		"infra/helm/layer/Chart.yaml":                  "apiVersion: v2\nname: layer\nversion: 0.1.0\n",
		"infra/helm/layer/values-demo.yaml":            "documentCache:\n  storage:\n    pvc:\n      enabled: true\n",
		"infra/helm/layer/values-indexing.yaml":        "documentCache:\n  karpenter:\n    enabled: true\n",
		"infra/helm/layer/values-azure.yaml":           "cloud: azure\nobjectStore:\n  url: az://layer\n",
		"infra/helm/layer/crds/hevlayer.com_crds.yaml": "apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: vectorstores.hevlayer.com\n",
		"scripts/deploy-lb-controller.sh":              "#!/bin/sh\nexit 0\n",
		"scripts/deploy-karpenter.sh":                  "#!/bin/sh\nexit 0\n",
	} {
		mode := os.FileMode(0o644)
		if strings.HasSuffix(name, ".sh") {
			mode = 0o755
		}
		if err := os.WriteFile(filepath.Join(root, name), []byte(contents), mode); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func fakeInstallTools(t *testing.T) (path, logPath, valuesPath string) {
	t.Helper()
	bin := t.TempDir()
	logPath = filepath.Join(t.TempDir(), "commands.log")
	valuesPath = filepath.Join(t.TempDir(), "values.yaml")
	tools := map[string]string{
		"aws":     "#!/bin/sh\necho aws \"$@\" >> \"$INSTALL_TEST_LOG\"\n",
		"kubectl": "#!/bin/sh\necho kubectl \"$@\" >> \"$INSTALL_TEST_LOG\"\n",
		"helm": `#!/bin/sh
echo helm "$@" >> "$INSTALL_TEST_LOG"
if [ "${INSTALL_TEST_EXPECT_KEYLESS:-}" = "1" ]; then
  if [ "${TURBOPUFFER_API_KEY+x}${LAYER_LUXIR_GATEWAY_API_KEY+x}" ]; then exit 1; fi
fi
previous=""
for argument in "$@"; do
  if [ "$previous" = "-f" ]; then values="$argument"; fi
  previous="$argument"
done
if [ -n "${values:-}" ] && [ -f "$values" ]; then cp "$values" "$INSTALL_TEST_VALUES"; fi
`,
		"terraform": `#!/bin/sh
echo terraform "$@" >> "$INSTALL_TEST_LOG"
previous=""
for argument in "$@"; do
  if [ "$previous" = "-raw" ]; then
    case "$argument" in
      layer_s3_bucket_name) echo bucket ;;
      cluster_name) echo test-cluster ;;
      layer_namespace) echo test-namespace ;;
      layer_gateway_role_arn) echo gateway-role ;;
      layer_service_account_name) echo gateway-sa ;;
      layer_dashboard_role_arn) echo dashboard-role ;;
      layer_dashboard_service_account_name) echo dashboard-sa ;;
      karpenter_node_instance_profile_name) echo node-profile ;;
      resource_group_name) echo test-rg ;;
      storage_account_name) echo teststorage ;;
      object_store_url) echo "az://layer" ;;
    esac
  fi
  if [ "$previous" = "-json" ]; then
    case "$argument" in
      workload_identity_client_ids) echo '{"gateway":"gw-client-id","dashboard":"db-client-id","operator":"op-client-id","worker":"wk-client-id"}' ;;
    esac
  fi
  previous="$argument"
done
`,
		"az": `#!/bin/sh
echo az "$@" >> "$INSTALL_TEST_LOG"
case "$1" in
  account) echo "fake-subscription-id" ;;
esac
`,
	}
	for name, script := range tools {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return bin + string(os.PathListSeparator) + os.Getenv("PATH"), logPath, valuesPath
}

func TestInstallDryRunDefaultsToDemo(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--turbopuffer-api-key", "tpuf_secret_value_123", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	for _, want := range []string{
		"values-demo.yaml",
		"system_node_instance_type=m8g.large",
		"system_node_data_volume_size=80",
		"helm upgrade --install layer",
	} {
		if !strings.Contains(stdout, want) && !strings.Contains(stderr, want) {
			t.Fatalf("dry-run output missing %q\nstdout=%s\nstderr=%s", want, stdout, stderr)
		}
	}
	if strings.Contains(stdout+stderr, "tpuf_secret_value_123") {
		t.Fatalf("dry-run output leaks API key: %s%s", stdout, stderr)
	}
}

func TestInstallDryRunResolvesIndexingOverlay(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--profile", "indexing", "--aws-profile", "sandbox", "--turbopuffer-api-key", "key", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "values-indexing.yaml") || !strings.Contains(stderr, "AWS profile       sandbox") {
		t.Fatalf("profile resolution missing\nstdout=%s\nstderr=%s", stdout, stderr)
	}
}

func TestInstallRejectsUnknownProfile(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	_, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--profile", "production", "--turbopuffer-api-key", "key", "--dry-run",
	})
	if code != ExitUsage || !strings.Contains(stderr, "demo or indexing") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestInstallEnvCompatibility(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{
		Stdin: strings.NewReader(""),
		Env: map[string]string{
			"AWS_REGION": "us-west-2", "CLUSTER_NAME": "env-cluster", "NAMESPACE": "env-ns",
			"HELM_RELEASE": "env-release", "LAYER_VERSION": "v1.2.3", "TURBOPUFFER_API_KEY": "env-key",
			"SYSTEM_NODE_INSTANCE_TYPE": "m8g.xlarge", "AWS_PROFILE": "disposable",
		},
		HomeDir: t.TempDir(), Version: "test",
	}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--source", source, "--dry-run"})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stderr, "Vector store      turbopuffer") {
		t.Fatal("key-driven install did not select Turbopuffer")
	}
	for _, want := range []string{"region=us-west-2", "cluster_name=env-cluster", "kubernetes_namespace=env-ns", "system_node_instance_type=m8g.xlarge", "helm upgrade --install env-release"} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout missing %q: %s", want, stdout)
		}
	}
}

func TestInstallNonInteractiveRequiresYes(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--source", source, "--turbopuffer-api-key", "key"})
	if code != ExitUsage || !strings.Contains(stderr, "--yes") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestInstallNonInteractiveRequiresTurbopufferKey(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--source", source, "--store", "turbopuffer", "--yes"})
	if code != ExitUsage || !strings.Contains(stderr, "TURBOPUFFER_API_KEY") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestInstallRejectsBadSource(t *testing.T) {
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--source", t.TempDir(), "--turbopuffer-api-key", "key", "--dry-run"})
	if code != ExitUsage || !strings.Contains(stderr, "git clone https://github.com/hev/layer") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestInstallRejectsInvalidSkipTerraformEnv(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{"SKIP_TERRAFORM": "yes"}, HomeDir: t.TempDir(), Version: "test"}
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--source", source, "--turbopuffer-api-key", "key", "--dry-run"})
	if code != ExitUsage || !strings.Contains(stderr, "must be 0 or 1") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestInstallWizardPromptsForMissingSecret(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{
		Stdin: strings.NewReader("\ntpuf-key\nn\n"), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test",
		StdinIsTerminal: true, StdoutIsTerminal: true,
	}
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--source", source})
	if code != ExitFailed || !strings.Contains(stderr, "Turbopuffer API key") || !strings.Contains(stderr, "install aborted") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestInstallSourceDoesNotDependOnLegacyInstaller(t *testing.T) {
	source := fakeInstallSource(t)
	if !isInstallSource(source) {
		t.Fatal("deployment tree without scripts/install-layer.sh must be accepted")
	}
}

func TestRenderInstallValues(t *testing.T) {
	values, err := renderInstallValues(installOptions{
		region: "us-east-2", tpufKey: "tpuf", layerVersion: "v1.2.3", dashboardUser: "operator", licenseToken: "licensed",
	}, "password", map[string]string{
		"cluster_name": "cluster", "layer_s3_bucket_name": "bucket", "layer_service_account_name": "gateway-sa",
		"layer_gateway_role_arn": "gateway-role", "layer_dashboard_service_account_name": "dashboard-sa",
		"layer_dashboard_role_arn": "dashboard-role", "karpenter_node_instance_profile_name": "nodes",
	})
	if err != nil {
		t.Fatal(err)
	}
	text := string(values)
	for _, want := range []string{"apiKey: tpuf", "region: aws-us-east-2", "layer-gateway-pro:v1.2.3", "token: licensed", "instanceProfile: nodes", "storage"} {
		if want == "storage" {
			if strings.Contains(text, want) {
				t.Fatalf("generated values must leave profile-owned storage settings to the overlay: %s", text)
			}
			continue
		}
		if !strings.Contains(text, want) {
			t.Fatalf("rendered values missing %q: %s", want, text)
		}
	}
}

func TestInstallExecutesTerraformProfileOverlayAndHelm(t *testing.T) {
	source := fakeInstallSource(t)
	path, logPath, valuesPath := fakeInstallTools(t)
	t.Setenv("PATH", path)
	opts := Options{
		Stdin: strings.NewReader(""),
		Env: map[string]string{
			"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath,
			"TURBOPUFFER_API_KEY": "tpuf-integration", "DASHBOARD_PASSWORD": "dashboard-secret",
		},
		HomeDir: t.TempDir(), Version: "test",
	}
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--source", source, "--store", "turbopuffer", "--profile", "indexing", "--yes"})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	commands, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	commandText := string(commands)
	for _, want := range []string{
		"aws sts get-caller-identity",
		"terraform -chdir=" + filepath.Join(source, "infra", "terraform") + " apply",
		"system_node_instance_type=m8g.large",
		"system_node_data_volume_size=80",
		"values-indexing.yaml",
		"kubectl -n test-namespace rollout status",
	} {
		if !strings.Contains(commandText, want) {
			t.Fatalf("command log missing %q: %s", want, commandText)
		}
	}
	values, err := os.ReadFile(valuesPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(commandText, "installer_enable_network_policy") {
		t.Fatal("Turbopuffer install enabled Luxir network policy provisioning")
	}
	if !strings.Contains(string(values), "kind: turbopuffer") || !strings.Contains(string(values), "apiKey: tpuf-integration") || !strings.Contains(string(values), "password: dashboard-secret") {
		t.Fatalf("generated Helm values incomplete: %s", values)
	}
}

func TestInstallStatusReportsHealthAndCacheUtilization(t *testing.T) {
	path, logPath, valuesPath := fakeInstallTools(t)
	t.Setenv("PATH", path)
	opts := Options{
		Stdin:   strings.NewReader(""),
		Env:     map[string]string{"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath},
		HomeDir: t.TempDir(), Version: "test",
	}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{"install", "status", "--cluster-name", "status-cluster"})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "Health: healthy") || !strings.Contains(stdout, "Workload health") || !strings.Contains(stdout, "Document-cache node utilization") {
		t.Fatalf("status headings missing: %s", stdout)
	}
	commands, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"aws eks update-kubeconfig --region us-east-1 --name status-cluster", "helm status layer", "kubectl top nodes -l layer.hev.dev/node-role=document-cache"} {
		if !strings.Contains(string(commands), want) {
			t.Fatalf("status command log missing %q: %s", want, commands)
		}
	}
}

func TestInstallUninstallDryRun(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "uninstall", "--source", source, "--profile", "indexing", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "helm uninstall layer") || !strings.Contains(stdout, "terraform") || strings.Contains(stdout, "install-layer.sh") {
		t.Fatalf("unexpected teardown plan: %s", stdout)
	}
}

func TestInstallUninstallRemovesComponentsThenTerraform(t *testing.T) {
	source := fakeInstallSource(t)
	path, logPath, valuesPath := fakeInstallTools(t)
	t.Setenv("PATH", path)
	opts := Options{
		Stdin:   strings.NewReader(""),
		Env:     map[string]string{"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath},
		HomeDir: t.TempDir(), Version: "test",
	}
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "uninstall", "--source", source, "--yes"})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	commands, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(commands)
	for _, want := range []string{
		"helm uninstall layer --namespace layer --ignore-not-found --wait",
		"helm uninstall karpenter --namespace kube-system --ignore-not-found --wait",
		"kubectl delete namespace layer --ignore-not-found --wait=true",
		"terraform -chdir=" + filepath.Join(source, "infra", "terraform") + " destroy -auto-approve",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("teardown command log missing %q: %s", want, text)
		}
	}
	if strings.Index(text, "helm uninstall layer") > strings.Index(text, "terraform ") {
		t.Fatalf("Terraform destroy ran before Helm teardown: %s", text)
	}
}

func TestInstallHelpSurfaces(t *testing.T) {
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"install", "--help"}, "--profile"},
		{[]string{"install", "--help"}, "--cloud"},
		{[]string{"install", "status", "--help"}, "workload health"},
		{[]string{"install", "status", "--help"}, "--cloud"},
		{[]string{"install", "uninstall", "--help"}, "--skip-terraform"},
		{[]string{"install", "uninstall", "--help"}, "--cloud"},
	}
	for _, tc := range cases {
		args := tc.args
		stdout, stderr, code := runCLIWithOptions(t, opts, args)
		if code != ExitOK {
			t.Fatalf("args=%v code=%d stderr=%s", args, code, stderr)
		}
		if !strings.Contains(stdout, tc.want) {
			t.Fatalf("args=%v help missing %q: %s", args, tc.want, stdout)
		}
	}
}

func TestInstallRejectsInvalidCloud(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	_, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "unsupported", "--dry-run",
	})
	if code != ExitUsage || !strings.Contains(stderr, "must be aws, azure or gcp") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestInstallAzureLuxirUsesAzureNodeType(t *testing.T) {
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", fakeInstallSource(t), "--cloud", "azure", "--store", "luxir", "--dry-run",
	})
	if code != ExitOK || !strings.Contains(stdout+stderr, "nvme_pool_vm_size=Standard_L8as_v3") {
		t.Fatalf("expected the Azure demo VM size, got code=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
}

func TestInstallAzureDryRunDemoProfile(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	for _, want := range []string{
		"values-azure.yaml",
		"nvme_pool_vm_size=Standard_L8as_v3",
		"terraform -chdir=",
		"infra/terraform/azure",
		"az aks get-credentials",
		"helm upgrade --install cert-manager",
		"kubectl apply --server-side --field-manager=layer-crds",
		"kubectl wait --for=condition=Established crd/vectorstores.hevlayer.com",
		"helm upgrade --install layer",
		"--reset-values --server-side=false",
	} {
		if !strings.Contains(stdout, want) && !strings.Contains(stderr, want) {
			t.Fatalf("azure dry-run output missing %q\nstdout=%s\nstderr=%s", want, stdout, stderr)
		}
	}
	if strings.Contains(stdout, "TURBOPUFFER_API_KEY") || strings.Contains(stderr, "TURBOPUFFER_API_KEY") {
		t.Fatalf("azure install must not require TURBOPUFFER_API_KEY\nstdout=%s\nstderr=%s", stdout, stderr)
	}
}

func TestInstallAzureDryRunIndexingProfile(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure", "--profile", "indexing", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "nvme_pool_vm_size=Standard_L16as_v3") {
		t.Fatalf("indexing profile must use Standard_L16as_v3\nstdout=%s", stdout)
	}
}

func TestInstallAzureDryRunNodeTypeOverride(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure", "--node-type", "Standard_L32as_v3", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "nvme_pool_vm_size=Standard_L32as_v3") {
		t.Fatalf("--node-type override missing\nstdout=%s", stdout)
	}
}

func TestInstallAzureDryRunSkipTerraform(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure", "--skip-terraform", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if strings.Contains(stdout, "terraform -chdir=") {
		t.Fatalf("--skip-terraform dry-run should omit terraform commands\nstdout=%s", stdout)
	}
	if !strings.Contains(stdout, "helm upgrade --install layer") {
		t.Fatalf("--skip-terraform dry-run should still show helm\nstdout=%s", stdout)
	}
}

func TestInstallAzurePlanShowsDefaults(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	_, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	for _, want := range []string{
		"Install plan (Azure)",
		"Region            eastus2",
		"Cluster           layer",
		"Resource group    layer",
		"NVMe pool VM      Standard_L8as_v3",
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("plan missing %q\nstderr=%s", want, stderr)
		}
	}
}

func TestInstallAzureEnvDefaults(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{
		Stdin: strings.NewReader(""),
		Env: map[string]string{
			"LAYER_CLOUD":           "azure",
			"AZURE_SUBSCRIPTION_ID": "sub-from-env",
			"AZURE_RESOURCE_GROUP":  "rg-from-env",
			"AZURE_LOCATION":        "westus3",
			"CLUSTER_NAME":          "env-cluster",
		},
		HomeDir: t.TempDir(), Version: "test",
	}
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--source", source, "--dry-run"})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	for _, want := range []string{
		"Region            westus3",
		"Resource group    rg-from-env",
		"Cluster           env-cluster",
		"Subscription      sub-from-env",
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("plan missing %q\nstderr=%s", want, stderr)
		}
	}
}

func TestInstallAzureExecuteHappyPath(t *testing.T) {
	source := fakeInstallSource(t)
	path, logPath, valuesPath := fakeInstallTools(t)
	t.Setenv("PATH", path)
	opts := Options{
		Stdin: strings.NewReader(""),
		Env: map[string]string{
			"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath,
			"DASHBOARD_PASSWORD": "dashboard-secret", "LICENSE_TOKEN": "v4.public.test-license",
		},
		HomeDir: t.TempDir(), Version: "test",
	}
	_, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure", "--subscription", "test-sub-id",
		"--resource-group", "test-rg", "--yes",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	commands, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	commandText := string(commands)
	for _, want := range []string{
		"terraform -chdir=" + filepath.Join(source, "infra", "terraform", "azure") + " init",
		"terraform -chdir=" + filepath.Join(source, "infra", "terraform", "azure") + " apply",
		"resource_group_name=test-rg",
		"nvme_pool_vm_size=Standard_L8as_v3",
		"az aks get-credentials -g test-rg -n test-cluster --overwrite-existing",
		"helm upgrade --install cert-manager",
		"kubectl patch nginxingresscontroller",
		"kubectl apply -f -",
		"kubectl apply --server-side --field-manager=layer-crds --force-conflicts",
		"kubectl wait --for=condition=Established crd/vectorstores.hevlayer.com",
		"kubectl -n layer get secret layer-azure-gateway-auth",
		"kubectl -n layer create secret generic layer-azure-gateway-auth",
		"helm upgrade --install layer",
		"values-azure.yaml",
		"--reset-values --server-side=false",
		"kubectl -n layer rollout status",
	} {
		if !strings.Contains(commandText, want) {
			t.Fatalf("command log missing %q:\n%s", want, commandText)
		}
	}
	values, err := os.ReadFile(valuesPath)
	if err != nil {
		t.Fatal(err)
	}
	valuesText := string(values)
	for _, want := range []string{
		"clientId: gw-client-id",
		"clientId: db-client-id",
		"clientId: op-client-id",
		"clientId: wk-client-id",
		"storageAccountName: teststorage",
		"url: az://layer",
		"password: dashboard-secret",
		"existingSecret: hevlayer-license",
		"layer-gateway-luxir:",
	} {
		if !strings.Contains(valuesText, want) {
			t.Fatalf("generated Azure values missing %q:\n%s", want, valuesText)
		}
	}
	if strings.Contains(commandText, "dashboard-secret") {
		t.Fatalf("dashboard password leaked to command log:\n%s", commandText)
	}
	if strings.Contains(commandText, "v4.public.test-license") {
		t.Fatalf("license token leaked to command log:\n%s", commandText)
	}
}

func TestInstallAzureExecuteSkipTerraform(t *testing.T) {
	source := fakeInstallSource(t)
	path, logPath, valuesPath := fakeInstallTools(t)
	t.Setenv("PATH", path)
	opts := Options{
		Stdin: strings.NewReader(""),
		Env: map[string]string{
			"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath,
			"DASHBOARD_PASSWORD": "pw",
		},
		HomeDir: t.TempDir(), Version: "test",
	}
	_, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure", "--skip-terraform",
		"--subscription", "sub", "--resource-group", "rg", "--yes",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	commands, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	commandText := string(commands)
	if !strings.Contains(commandText, "terraform -chdir=") {
		t.Log("terraform output reads are still expected even with --skip-terraform")
	}
	if strings.Contains(commandText, "terraform") && strings.Contains(commandText, "apply") {
		if idx := strings.Index(commandText, "apply -auto-approve"); idx >= 0 {
			t.Fatalf("--skip-terraform should skip terraform apply:\n%s", commandText)
		}
	}
	if !strings.Contains(commandText, "helm upgrade --install layer") {
		t.Fatalf("--skip-terraform should still run helm:\n%s", commandText)
	}
}

func TestInstallAzureStatusReportsHealth(t *testing.T) {
	path, logPath, valuesPath := fakeInstallTools(t)
	t.Setenv("PATH", path)
	opts := Options{
		Stdin:   strings.NewReader(""),
		Env:     map[string]string{"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath},
		HomeDir: t.TempDir(), Version: "test",
	}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "status", "--cloud", "azure", "--cluster-name", "az-cluster",
		"--resource-group", "az-rg",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "Health: healthy") || !strings.Contains(stdout, "(azure)") {
		t.Fatalf("azure status headings missing: %s", stdout)
	}
	commands, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"az aks get-credentials -g az-rg -n az-cluster --overwrite-existing",
		"helm status layer",
	} {
		if !strings.Contains(string(commands), want) {
			t.Fatalf("azure status command log missing %q: %s", want, commands)
		}
	}
	if strings.Contains(string(commands), "aws ") {
		t.Fatalf("azure status must not call aws: %s", commands)
	}
}

func TestInstallAzureUninstallDryRun(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{Stdin: strings.NewReader(""), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test"}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "uninstall", "--source", source, "--cloud", "azure", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(stdout, "helm uninstall layer") {
		t.Fatalf("azure uninstall dry-run missing helm uninstall: %s", stdout)
	}
	if !strings.Contains(stdout, "infra/terraform/azure") {
		t.Fatalf("azure uninstall dry-run should reference azure terraform dir: %s", stdout)
	}
}

func TestInstallAzureUninstallExecute(t *testing.T) {
	source := fakeInstallSource(t)
	path, logPath, valuesPath := fakeInstallTools(t)
	t.Setenv("PATH", path)
	opts := Options{
		Stdin: strings.NewReader(""),
		Env: map[string]string{
			"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath,
		},
		HomeDir: t.TempDir(), Version: "test",
	}
	_, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "uninstall", "--source", source, "--cloud", "azure",
		"--resource-group", "az-rg", "--yes",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	commands, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(commands)
	for _, want := range []string{
		"az aks get-credentials -g az-rg -n layer --overwrite-existing",
		"helm uninstall layer --namespace layer --ignore-not-found --wait",
		"kubectl delete namespace layer --ignore-not-found --wait=true",
		"terraform -chdir=" + filepath.Join(source, "infra", "terraform", "azure") + " destroy",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("azure uninstall command log missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "aws ") {
		t.Fatalf("azure uninstall must not call aws:\n%s", text)
	}
}

func TestInstallAzureNoSecretsLeakedInDryRun(t *testing.T) {
	source := fakeInstallSource(t)
	opts := Options{
		Stdin:   strings.NewReader(""),
		Env:     map[string]string{},
		HomeDir: t.TempDir(), Version: "test",
	}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure",
		"--license-token", "v4.public.secret_token_value",
		"--dashboard-password", "super_secret_password",
		"--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	output := stdout + stderr
	if strings.Contains(output, "super_secret_password") {
		t.Fatalf("dashboard password leaked in dry-run output")
	}
	if strings.Contains(output, "v4.public.secret_token_value") {
		t.Fatalf("license token leaked in dry-run output")
	}
}

func TestInstallAzureSubscriptionFallback(t *testing.T) {
	source := fakeInstallSource(t)
	path, logPath, valuesPath := fakeInstallTools(t)
	t.Setenv("PATH", path)
	opts := Options{
		Stdin: strings.NewReader(""),
		Env: map[string]string{
			"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath,
			"DASHBOARD_PASSWORD": "pw",
		},
		HomeDir: t.TempDir(), Version: "test",
	}
	_, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", source, "--cloud", "azure", "--resource-group", "rg", "--yes",
	})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	commands, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(commands), "az account show --query id -o tsv") {
		t.Fatalf("expected az account show fallback: %s", commands)
	}
}

func TestRenderInstallValuesAzure(t *testing.T) {
	values, err := renderInstallValuesAzure(
		installOptions{
			layerVersion:  "v1.0.0",
			dashboardUser: "admin",
			licenseToken:  "v4.public.test",
		},
		"password",
		map[string]string{
			"storage_account_name": "teststorage",
			"object_store_url":     "az://layer",
		},
		map[string]string{
			"gateway": "gw-id", "dashboard": "db-id", "operator": "op-id", "worker": "wk-id",
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	text := string(values)
	for _, want := range []string{
		"layer-gateway-luxir:v1.0.0",
		"layer-operator:v1.0.0",
		"layer-dashboard:v1.0.0",
		"storageAccountName: teststorage",
		"url: az://layer",
		"clientId: gw-id",
		"clientId: db-id",
		"clientId: op-id",
		"clientId: wk-id",
		"user: admin",
		"password: password",
		"existingSecret: hevlayer-license",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("azure values missing %q: %s", want, text)
		}
	}
	if strings.Contains(text, "turbopuffer") || strings.Contains(text, "s3") || strings.Contains(text, "roleArn") {
		t.Fatalf("azure values must not contain AWS-specific fields: %s", text)
	}
}

func TestInstallLuxirDryRunWithoutTurbopufferKey(t *testing.T) {
	opts := Options{
		Stdin: strings.NewReader("\n"), Env: map[string]string{}, HomeDir: t.TempDir(), Version: "test",
		StdinIsTerminal: true, StdoutIsTerminal: true,
	}
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{
		"install", "--source", fakeInstallSource(t), "--store", "luxir", "--dry-run",
	})
	if code != ExitOK {
		t.Fatalf("dry run failed with exit code %d: %s", code, stderr)
	}
	for _, want := range []string{"Vector store      luxir", "installer_enable_network_policy=true", "system_node_instance_type=m7i.xlarge", "dedicated Luxir"} {
		if !strings.Contains(stdout+stderr, want) {
			t.Errorf("plan missing %q", want)
		}
	}
	if strings.Contains(stdout+stderr, "Turbopuffer API key") {
		t.Fatal("Luxir dry run requested a Turbopuffer API key")
	}
}

func TestInstallLuxirNonInteractive(t *testing.T) {
	for _, test := range []struct {
		name    string
		args    []string
		tpufKey string
	}{
		{name: "no upstream key"},
		{name: "ignore upstream key", args: []string{"--turbopuffer-api-key", "mock-flag-key"}, tpufKey: "mock-env-key"},
	} {
		t.Run(test.name, func(t *testing.T) {
			path, logPath, valuesPath := fakeInstallTools(t)
			t.Setenv("PATH", path)
			opts := Options{
				Stdin: strings.NewReader(""),
				Env: map[string]string{
					"PATH": path, "INSTALL_TEST_LOG": logPath, "INSTALL_TEST_VALUES": valuesPath,
					"INSTALL_TEST_EXPECT_KEYLESS": "1", "DASHBOARD_PASSWORD": "mock-dashboard-password",
					"LAYER_LUXIR_GATEWAY_IMAGE":   "registry.example/layer-gateway-luxir:preview",
					"LAYER_LUXIR_IMAGE":           "registry.example/luxir:preview",
					"LAYER_LUXIR_GATEWAY_API_KEY": "mock-gateway-key",
				},
				HomeDir: t.TempDir(), Version: "test",
			}
			if test.tpufKey != "" {
				opts.Env["TURBOPUFFER_API_KEY"] = test.tpufKey
			}
			source := fakeInstallSource(t)
			args := append([]string{"install", "--source", source, "--store", "luxir", "--profile", "indexing", "--yes"}, test.args...)
			stdout, stderr, code := runCLIWithOptions(t, opts, args)
			if code != ExitOK {
				t.Fatalf("mock install exited %d", code)
			}
			commands, err := os.ReadFile(logPath)
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{" apply ", "installer_enable_network_policy=true", "system_node_instance_type=m7i.xlarge", "helm upgrade --install", "values-indexing.yaml", "rollout status"} {
				if !strings.Contains(string(commands), want) {
					t.Errorf("command log missing %q", want)
				}
			}
			values, err := os.ReadFile(valuesPath)
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []string{
				"kind: luxir", "mode: keys", "name: worker", "apiKey: mock-gateway-key",
				"registry.example/layer-gateway-luxir:preview", "registry.example/luxir:preview",
				"storageClassName: gp3", "kubernetes.io/arch: amd64",
			} {
				if !strings.Contains(string(values), want) {
					t.Error("generated Luxir Helm values are incomplete")
				}
			}
			if strings.Contains(string(values), "turbopuffer") || strings.Contains(string(values), "credential:") {
				t.Error("Luxir values include upstream Turbopuffer configuration")
			}
			for _, secret := range []string{"mock-flag-key", "mock-env-key", "mock-gateway-key", "mock-dashboard-password"} {
				if strings.Contains(stdout+stderr+string(commands), secret) {
					t.Error("credential appeared in command output")
				}
			}
		})
	}
}
