package cmd

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/spf13/cobra"
	"sigs.k8s.io/yaml"
)

func isGCPSource(dir string) bool {
	for _, file := range []string{"infra/terraform/gcp/main.tf", "infra/helm/layer/Chart.yaml", "infra/helm/layer/values-gcp.yaml"} {
		if info, err := os.Stat(filepath.Join(dir, file)); err != nil || info.IsDir() {
			return false
		}
	}
	return true
}

func (app App) configureGCP(cmd *cobra.Command, opts *installOptions) error {
	for _, flag := range []string{"aws-profile", "subscription", "resource-group", "profile", "turbopuffer-api-key", "dashboard-user", "dashboard-password"} {
		if cmd.Flags().Changed(flag) {
			return cliError{message: "--" + flag + " is unavailable for --cloud gcp", code: ExitUsage}
		}
	}
	env := app.opts.Env
	if err := validateSkipTerraform(env); err != nil {
		return err
	}
	opts.skipTerraform = opts.skipTerraform || strings.TrimSpace(env["SKIP_TERRAFORM"]) == "1"
	if opts.skipTerraform && opts.provisionOnly {
		return cliError{message: "--provision-only conflicts with --skip-terraform", code: ExitUsage}
	}
	stringEnvDefault(&opts.project, env, "GOOGLE_CLOUD_PROJECT", "")
	stringEnvDefault(&opts.region, env, "GOOGLE_CLOUD_REGION", "us-central1")
	stringEnvDefault(&opts.zone, env, "GOOGLE_CLOUD_ZONE", opts.region+"-c")
	stringEnvDefault(&opts.nodeType, env, "SYSTEM_NODE_INSTANCE_TYPE", "c4a-highmem-32")
	stringEnvDefault(&opts.clusterName, env, "CLUSTER_NAME", "layer")
	stringEnvDefault(&opts.namespace, env, "NAMESPACE", "layer")
	stringEnvDefault(&opts.helmRelease, env, "HELM_RELEASE", "layer")
	stringEnvDefault(&opts.layerVersion, env, "LAYER_VERSION", "latest")
	stringEnvDefault(&opts.licenseToken, env, "LICENSE_TOKEN", "")
	for _, field := range []struct{ name, value, pattern string }{
		{"project", opts.project, "^[a-z][a-z0-9-]{4,28}[a-z0-9]$"},
		{"region", opts.region, "^[a-z]+-[a-z]+[0-9]+$"},
		{"zone", opts.zone, "^" + regexp.QuoteMeta(opts.region) + "-[a-z]$"},
		{"cluster-name", opts.clusterName, "^[a-z]([a-z0-9-]{0,20}[a-z0-9])?$"},
		{"namespace", opts.namespace, "^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$"},
		{"helm-release", opts.helmRelease, "^[a-z0-9]([a-z0-9-]{0,51}[a-z0-9])?$"},
		{"node-type", opts.nodeType, "^[a-z][a-z0-9-]+$"},
		{"version", opts.layerVersion, "^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$"},
	} {
		if !regexp.MustCompile(field.pattern).MatchString(field.value) {
			return cliError{message: "missing or invalid --" + field.name + " for GCP", code: ExitUsage}
		}
	}
	return nil
}

func gcpValues(opts installOptions, out map[string]string) ([]byte, error) {
	for key, want := range map[string]string{"project": opts.project, "region": opts.region, "zone": opts.zone, "cluster": opts.clusterName, "namespace": opts.namespace} {
		if out[key] != want {
			return nil, fmt.Errorf("Terraform %s does not match requested GCP install", key)
		}
	}
	for _, key := range []string{"object_store", "email", "service_account", "registry"} {
		if strings.TrimSpace(out[key]) == "" {
			return nil, fmt.Errorf("missing Terraform install output %s", key)
		}
	}
	values := map[string]any{
		"cloud":          "gcp",
		"serviceAccount": map[string]string{"name": out["service_account"], "gcpServiceAccount": out["email"]},
		"objectStore":    map[string]string{"url": out["object_store"]},
		"vectorStore":    map[string]any{"kind": "luxir", "endpoint": map[string]string{"region": "gcp-" + opts.region}},
		"gateway":        map[string]string{"image": out["registry"] + "/layer-gateway-luxir:" + opts.layerVersion},
		"luxir":          map[string]any{"enabled": true, "image": out["registry"] + "/luxir:" + opts.layerVersion},
	}
	if opts.licenseToken != "" {
		values["license"] = map[string]string{"token": opts.licenseToken}
	}
	return yaml.Marshal(values)
}

func (app App) runGCPInstall(cmd *cobra.Command, opts installOptions) error {
	if err := app.configureGCP(cmd, &opts); err != nil {
		return err
	}
	source, err := app.findInstallSource(opts.source, isGCPSource)
	if err != nil {
		return err
	}
	tf := "-chdir=" + filepath.Join(source, "infra", "terraform", "gcp")
	chart := filepath.Join(source, "infra", "helm", "layer")
	apply := []string{tf, "apply", "-input=false", "-auto-approve", "-var", "project_id=" + opts.project, "-var", "region=" + opts.region, "-var", "zone=" + opts.zone, "-var", "cluster_name=" + opts.clusterName, "-var", "kubernetes_namespace=" + opts.namespace, "-var", "machine_type=" + opts.nodeType}
	creds := []string{"container", "clusters", "get-credentials", opts.clusterName, "--project", opts.project, "--zone", opts.zone}
	helm := []string{"upgrade", "--install", opts.helmRelease, chart, "--namespace", opts.namespace, "--create-namespace", "-f", filepath.Join(chart, "values-gcp.yaml"), "-f", "-", "--wait", "--timeout", "10m"}
	stdout, stderr := cmd.OutOrStdout(), cmd.ErrOrStderr()
	fmt.Fprintf(stderr, "GCP project %s, cluster %s in %s, namespace %s, image tag %s\n", opts.project, opts.clusterName, opts.zone, opts.namespace, opts.layerVersion)
	if opts.dryRun {
		if !opts.skipTerraform {
			fmt.Fprintf(stdout, "terraform %s init -input=false\nterraform %s\n", tf, strings.Join(apply, " "))
		}
		fmt.Fprintf(stdout, "terraform %s output -json install\n", tf)
		if !opts.provisionOnly {
			fmt.Fprintf(stdout, "gcloud %s\nhelm %s\n", strings.Join(creds, " "), strings.Join(helm, " "))
		}
		return nil
	}
	if !opts.assumeYes {
		return cliError{message: "pass --yes to install on GCP and accept resource charges", code: ExitUsage}
	}
	tools := []string{"terraform"}
	if !opts.provisionOnly {
		tools = append(tools, "gcloud", "gke-gcloud-auth-plugin", "helm")
	}
	if err := requireCommands(tools...); err != nil {
		return err
	}
	var env []string
	for k, v := range app.opts.Env {
		env = append(env, k+"="+v)
	}
	run := func(name string, args ...string) error {
		return runExternal(cmd.Context(), source, env, stdout, stderr, name, args...)
	}
	if !opts.skipTerraform {
		if err := run("terraform", tf, "init", "-input=false"); err != nil {
			return err
		}
		if err := run("terraform", apply...); err != nil {
			return err
		}
	}
	raw, err := captureExternal(cmd.Context(), source, env, stderr, "terraform", tf, "output", "-json", "install")
	if err != nil {
		return err
	}
	var out map[string]string
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return fmt.Errorf("read Terraform install output: %w", err)
	}
	values, err := gcpValues(opts, out)
	if err != nil {
		return err
	}
	if opts.provisionOnly {
		fmt.Fprintf(stdout, "Mirror layer-gateway-luxir and luxir to %s with tag %s, then replace --provision-only with --skip-terraform.\n", out["registry"], opts.layerVersion)
		return nil
	}
	for _, image := range []string{"layer-gateway-luxir", "luxir"} {
		ref := out["registry"] + "/" + image + ":" + opts.layerVersion
		if err := run("gcloud", "artifacts", "docker", "images", "describe", ref, "--project", opts.project, "--format=none"); err != nil {
			return fmt.Errorf("check access and mirror %s before resuming with --skip-terraform: %w", ref, err)
		}
	}
	// Keep gcloud and Helm on the same private context without changing the user's default.
	dir, err := os.MkdirTemp("", "layer-gke-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	env = withEnv(env, "KUBECONFIG", filepath.Join(dir, "config"))
	if err := run("gcloud", creds...); err != nil {
		return err
	}
	release := exec.CommandContext(cmd.Context(), "helm", helm...)
	release.Dir, release.Env = source, env
	release.Stdin, release.Stdout, release.Stderr = bytes.NewReader(values), stdout, stderr
	if err := release.Run(); err != nil {
		return fmt.Errorf("install GKE release: %w", err)
	}
	return nil
}
