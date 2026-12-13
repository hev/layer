package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func gcpTestOptions(t *testing.T) Options {
	t.Helper()
	root := t.TempDir()
	for _, name := range []string{"infra/terraform/gcp/main.tf", "infra/helm/layer/Chart.yaml", "infra/helm/layer/values-gcp.yaml"} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0644); err != nil {
			t.Fatal(err)
		}
	}
	return Options{Stdin: strings.NewReader(""), HomeDir: t.TempDir(), Version: "test", Env: map[string]string{
		"LAYER_SRC": root, "GOOGLE_CLOUD_PROJECT": "test-project", "AWS_REGION": "us-west-2", "TURBOPUFFER_API_KEY": "unused-secret",
	}}
}

func TestInstallGCPDryRun(t *testing.T) {
	opts := gcpTestOptions(t)
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--cloud", "gcp", "--store", "luxir", "--project", "my-project", "--region", "europe-west1", "--zone", "europe-west1-b", "--cluster-name", "search", "--namespace", "tenant", "--node-type", "c4a-highmem-32-lssd", "--dry-run"})
	if code != ExitOK {
		t.Fatalf("%d: %s", code, stderr)
	}
	for _, want := range []string{"infra/terraform/gcp", "project_id=my-project", "zone=europe-west1-b", "machine_type=c4a-highmem-32-lssd", "get-credentials search", "--namespace tenant", "values-gcp.yaml"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("missing %s in %s", want, stdout)
		}
	}
	for _, bad := range []string{"aws ", "us-west-2", "unused-secret", "karpenter", "turbopuffer"} {
		if strings.Contains(stdout+stderr, bad) {
			t.Errorf("unexpected %s", bad)
		}
	}
}

func TestInstallGCPValidation(t *testing.T) {
	for _, tc := range []struct{ args, want string }{
		{"--cloud unknown", "--cloud"},
		{"--cloud aws --project my-project", "--project"},
		{"--cloud gcp --project BAD", "--project"},
		{"--cloud gcp --zone europe-west1-a", "--zone"},
		{"--cloud gcp --namespace Bad", "--namespace"},
		{"--cloud gcp --profile demo", "--profile"},
		{"--cloud gcp --store turbopuffer", "--store"},
		{"--cloud gcp --subscription other", "--subscription"},
		{"--cloud gcp --turbopuffer-api-key fake", "--turbopuffer-api-key"},
		{"--cloud gcp --provision-only --skip-terraform", "--skip-terraform"},
		{"--cloud gcp", "--yes"},
	} {
		_, stderr, code := runCLIWithOptions(t, gcpTestOptions(t), strings.Fields("install "+tc.args))
		if code != ExitUsage || !strings.Contains(stderr, tc.want) {
			t.Errorf("%s: code %d stderr %s", tc.args, code, stderr)
		}
	}
	opts := gcpTestOptions(t)
	delete(opts.Env, "GOOGLE_CLOUD_PROJECT")
	_, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--cloud", "gcp", "--dry-run"})
	if code != ExitUsage || !strings.Contains(stderr, "--project") {
		t.Fatalf("%d %s", code, stderr)
	}
}

func TestInstallGCPReuseOutputs(t *testing.T) {
	opts := gcpTestOptions(t)
	bin := t.TempDir()
	for tool, script := range map[string]string{
		"terraform": `[ "$2 $3 $4" = "output -json install" ] || exit 1
echo '{"project":"test-project","region":"us-central1","zone":"us-central1-c","cluster":"layer","namespace":"layer","email":"gateway@test-project.iam.gserviceaccount.com","service_account":"layer-gateway","registry":"us-central1-docker.pkg.dev/test-project/layer","object_store":"gcs://test-state"}'`,
		"gcloud":                 `echo "$@"`,
		"helm":                   `echo "$@"; cat`,
		"gke-gcloud-auth-plugin": "exit 1",
	} {
		if err := os.WriteFile(filepath.Join(bin, tool), []byte("#!/bin/sh\n"+script+"\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	opts.Env["PATH"] = os.Getenv("PATH")
	args := []string{"install", "--cloud", "gcp", "--skip-terraform", "--version", "v1", "--yes"}
	stdout, stderr, code := runCLIWithOptions(t, opts, args)
	if code != ExitOK {
		t.Fatalf("%d: %s", code, stderr)
	}
	for _, want := range []string{"get-credentials layer --project test-project --zone us-central1-c", "values-gcp.yaml -f -", "cloud: gcp", "kind: luxir", "url: gcs://test-state", "gcpServiceAccount: gateway@test-project.iam.gserviceaccount.com", "image: us-central1-docker.pkg.dev/test-project/layer/layer-gateway-luxir:v1", "image: us-central1-docker.pkg.dev/test-project/layer/luxir:v1"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("missing %s in %s", want, stdout)
		}
	}
	stdout, stderr, code = runCLIWithOptions(t, opts, append(args, "--project", "other-project"))
	if code == ExitOK || !strings.Contains(stderr, "does not match") || strings.Contains(stdout, "get-credentials") {
		t.Fatalf("wrong project accepted: %s %s", stdout, stderr)
	}
}

func TestInstallGCPEnvironment(t *testing.T) {
	opts := gcpTestOptions(t)
	opts.Env["LAYER_CLOUD"] = "gcp"
	stdout, stderr, code := runCLIWithOptions(t, opts, []string{"install", "--dry-run", "--provision-only"})
	if code != ExitOK || !strings.Contains(stdout, "project_id=test-project") ||
		!strings.Contains(stdout, "machine_type=c4a-highmem-32\n") ||
		!strings.Contains(stdout, "zone=us-central1-c") || strings.Contains(stdout, "helm upgrade") {
		t.Fatalf("%d %s %s", code, stdout, stderr)
	}
	for _, sub := range []string{"status", "uninstall"} {
		_, stderr, code := runCLIWithOptions(t, opts, []string{"install", sub})
		if code != ExitUsage || !strings.Contains(stderr, "must be aws or azure") {
			t.Fatalf("%s: %d %s", sub, code, stderr)
		}
	}
}
