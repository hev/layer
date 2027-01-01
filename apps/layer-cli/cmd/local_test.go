package cmd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"sigs.k8s.io/yaml"
)

// fakeDocker records each invocation and answers the queries layer up makes.
const fakeDocker = `#!/bin/sh
printf '%s\n' "$*" >> "$DOCKER_LOG"
case "$*" in
  *" up -d") echo "compose progress" ; exit "${UP_EXIT:-0}" ;;
  *" port gateway 8080") [ -z "$NO_PORT" ] || { echo "no port 8080/tcp" >&2; exit 1; }; echo "$GATEWAY_ADDR" ;;
  *" port minio 9000") echo 0.0.0.0:19000 ;;
  *" port minio 9001") echo 127.0.0.1:19001 ;;
  *" config --format json") printf '%s' "$COMPOSE_MODEL" ;;
  *" logs "*) echo "gateway log line" ;;
  *" down"*) echo "compose progress"; exit "${DOWN_EXIT:-0}" ;;
  *) echo "unexpected: $*" >&2; exit 64 ;;
esac
`

const minioModel = `{"services":{"gateway":{"environment":{"OBJECT_STORE_URL":"s3://layer/prefix","UNSET":null}},
"minio":{"environment":{"MINIO_ROOT_USER":"layer","MINIO_ROOT_PASSWORD":"layer-local-dev"}}}}`

type localFixture struct {
	opts Options
	log  string
	file string
}

func newLocalFixture(t *testing.T, health http.HandlerFunc) localFixture {
	t.Helper()
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(fakeDocker), 0o755); err != nil {
		t.Fatal(err)
	}
	path := bin + string(os.PathListSeparator) + os.Getenv("PATH")
	t.Setenv("PATH", path)
	server := httptest.NewServer(health)
	t.Cleanup(server.Close)
	opts := defaultTestOptions(t, server.URL)
	log := filepath.Join(bin, "log")
	opts.Env = map[string]string{
		"PATH": path, "DOCKER_LOG": log, "COMPOSE_MODEL": minioModel,
		"GATEWAY_ADDR": strings.TrimPrefix(server.URL, "http://"),
	}
	return localFixture{opts: opts, log: log, file: filepath.Join(opts.HomeDir, ".hevlayer", "ce", "docker-compose.yml")}
}

func (f localFixture) calls(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile(f.log)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(raw)), "\n")
}

func (f localFixture) base() string {
	return "compose --project-directory " + filepath.Dir(f.file) + " -f " + f.file
}

func healthy(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }

func TestUpStartsEmbeddedStackAndWaitsForHealth(t *testing.T) {
	var probes atomic.Int32
	f := newLocalFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			t.Errorf("probed %s", r.URL.Path)
		}
		if probes.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	stdout, stderr, code := runCLIWithOptions(t, f.opts, []string{"up"})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if probes.Load() != 2 {
		t.Fatalf("health probes=%d, want a retry after the 503", probes.Load())
	}
	if got := f.calls(t)[0]; got != f.base()+" up -d" {
		t.Fatalf("first call %q", got)
	}
	written, err := os.ReadFile(f.file)
	if err != nil || string(written) != string(ceCompose) {
		t.Fatalf("embedded stack was not written: %v", err)
	}
	for _, want := range []string{
		"http://" + f.opts.Env["GATEWAY_ADDR"], "http://127.0.0.1:19000", "http://127.0.0.1:19001",
		"password layer-local-dev", "layer down\n", "layer down --clean\n", localQuickstartURL,
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("stdout lacks %q:\n%s", want, stdout)
		}
	}
	if strings.Contains(stdout, "compose progress") || !strings.Contains(stderr, "compose progress") {
		t.Errorf("Compose progress belongs on stderr")
	}
}

func TestUpJSON(t *testing.T) {
	for _, args := range [][]string{{"up", "--json"}, {"-o", "json", "up"}} {
		f := newLocalFixture(t, healthy)
		stdout, stderr, code := runCLIWithOptions(t, f.opts, args)
		if code != ExitOK {
			t.Fatalf("code=%d stderr=%s", code, stderr)
		}
		var report upReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatalf("stdout is not one JSON object: %v\n%s", err, stdout)
		}
		want := localObjectStore{Bucket: "layer", Endpoint: "http://127.0.0.1:19000", ConsoleURL: "http://127.0.0.1:19001", User: "layer"}
		if report.Status != "running" || report.GatewayURL != "http://"+f.opts.Env["GATEWAY_ADDR"] ||
			report.ObjectStore == nil || *report.ObjectStore != want || len(report.ComposeFiles) != 1 || report.ComposeFiles[0] != f.file {
			t.Fatalf("report=%+v", report)
		}
	}
}

func TestUpNeverPrintsAChosenPassword(t *testing.T) {
	f := newLocalFixture(t, healthy)
	f.opts.Env["COMPOSE_MODEL"] = strings.Replace(minioModel, "layer-local-dev", "chosen-secret", 1)
	for _, args := range [][]string{{"up"}, {"up", "--json"}} {
		stdout, stderr, code := runCLIWithOptions(t, f.opts, args)
		if code != ExitOK || strings.Contains(stdout+stderr, "chosen-secret") {
			t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout, stderr)
		}
	}
}

func TestUpWithComposeFiles(t *testing.T) {
	f := newLocalFixture(t, healthy)
	f.opts.Env["COMPOSE_MODEL"] = `{"services":{"gateway":{"environment":{}}}}`
	stdout, stderr, code := runCLIWithOptions(t, f.opts, []string{"up", "-f", "a.yml", "-f", "b.yml"})
	if code != ExitOK {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if got := f.calls(t)[0]; got != "compose -f a.yml -f b.yml up -d" {
		t.Fatalf("first call %q", got)
	}
	if _, err := os.Stat(f.file); !os.IsNotExist(err) {
		t.Fatalf("-f must not write the embedded stack: %v", err)
	}
	if strings.Contains(stdout, "MinIO") || !strings.Contains(stdout, `layer down -f "a.yml" -f "b.yml"`) {
		t.Fatalf("stdout=%s", stdout)
	}
}

func TestUpFailures(t *testing.T) {
	for _, tc := range []struct {
		name, key, value, want string
		args                   []string
		code                   int
	}{
		{"compose fails", "UP_EXIT", "3", "could not start the local stack", []string{"up"}, ExitFailed},
		{"gateway restarting", "NO_PORT", "1", "no port 8080/tcp", []string{"up", "--timeout", "1ms"}, ExitFailed},
		{"names output", "", "", "supports -o table or json", []string{"-o", "names", "up"}, ExitUsage},
		{"conflicting output", "", "", "--json cannot be combined", []string{"-o", "table", "up", "--json"}, ExitUsage},
		{"bad timeout", "", "", "--timeout must be greater than zero", []string{"up", "--timeout", "0s"}, ExitUsage},
		{"positional", "", "", "unknown command", []string{"up", "extra"}, ExitUsage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLocalFixture(t, healthy)
			f.opts.Env[tc.key] = tc.value
			stdout, stderr, code := runCLIWithOptions(t, f.opts, tc.args)
			if code != tc.code || stdout != "" || !strings.Contains(stderr, tc.want) {
				t.Fatalf("code=%d stdout=%q stderr=%s", code, stdout, stderr)
			}
			if tc.name == "gateway restarting" && !strings.Contains(stderr, "gateway log line") {
				t.Fatalf("gateway logs missing: %s", stderr)
			}
		})
	}
}

func TestLocalStackWithoutDocker(t *testing.T) {
	f := newLocalFixture(t, healthy)
	t.Setenv("PATH", t.TempDir())
	_, stderr, code := runCLIWithOptions(t, f.opts, []string{"up"})
	if code != ExitFailed || !strings.Contains(stderr, "docker is not installed") {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
}

func TestDown(t *testing.T) {
	for _, tc := range []struct {
		name, call string
		args       []string
		clean      bool
	}{
		{"keeps volumes", " down", []string{"down"}, false},
		{"clean", " down --volumes", []string{"down", "--clean"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLocalFixture(t, healthy)
			stdout, stderr, code := runCLIWithOptions(t, f.opts, tc.args)
			if code != ExitOK || strings.Contains(stdout, "is kept") == tc.clean {
				t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout, stderr)
			}
			stdout, stderr, code = runCLIWithOptions(t, f.opts, append(tc.args, "--json"))
			var report downReport
			if err := json.Unmarshal([]byte(stdout), &report); err != nil || code != ExitOK {
				t.Fatalf("code=%d err=%v stderr=%s", code, err, stderr)
			}
			if report.Status != "stopped" || report.VolumesRemoved != tc.clean {
				t.Fatalf("report=%+v", report)
			}
			for _, call := range f.calls(t) {
				if call != f.base()+tc.call {
					t.Fatalf("call %q", call)
				}
			}
		})
	}
	t.Run("custom file", func(t *testing.T) {
		f := newLocalFixture(t, healthy)
		if _, stderr, code := runCLIWithOptions(t, f.opts, []string{"down", "-f", "a.yml"}); code != ExitOK {
			t.Fatal(stderr)
		}
		if got := f.calls(t)[0]; got != "compose -f a.yml down" {
			t.Fatalf("call %q", got)
		}
	})
	t.Run("failure", func(t *testing.T) {
		f := newLocalFixture(t, healthy)
		f.opts.Env["DOWN_EXIT"] = "1"
		stdout, stderr, code := runCLIWithOptions(t, f.opts, []string{"down", "--clean", "--json"})
		if code != ExitFailed || stdout != "" || !strings.Contains(stderr, "could not stop") {
			t.Fatalf("code=%d stdout=%s stderr=%s", code, stdout, stderr)
		}
	})
}

// The CLI lives at apps/layer-cli here and in the public repository, and at
// public/ce/apps/layer-cli as the staged mirror. The canonical Compose file is
// at a different depth in each.
func TestEmbeddedComposeMatchesCE(t *testing.T) {
	for _, path := range []string{
		"../../../public/ce/docker-compose.yml", "../../../docker-compose.yml",
	} {
		canonical, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if string(canonical) != string(ceCompose) {
			t.Fatalf("cmd/ce/docker-compose.yml differs from %s; run node scripts/sync-cli-mirror.mjs", path)
		}
		return
	}
	t.Skip("built outside a repository checkout")
}

type composeModel struct {
	Name     string `json:"name"`
	Services map[string]struct {
		Image       string                                `json:"image"`
		Restart     string                                `json:"restart"`
		Entrypoint  []string                              `json:"entrypoint"`
		Ports       []string                              `json:"ports"`
		Networks    []string                              `json:"networks"`
		Volumes     []string                              `json:"volumes"`
		Environment map[string]string                     `json:"environment"`
		DependsOn   map[string]struct{ Condition string } `json:"depends_on"`
	} `json:"services"`
	Volumes  map[string]interface{}             `json:"volumes"`
	Networks map[string]struct{ Internal bool } `json:"networks"`
}

func TestEmbeddedComposeWiring(t *testing.T) {
	var model composeModel
	if err := yaml.Unmarshal(ceCompose, &model); err != nil {
		t.Fatal(err)
	}
	if model.Name != "hevlayer-ce" || len(model.Services) != 5 {
		t.Fatalf("name=%s services=%d", model.Name, len(model.Services))
	}
	images := map[string]string{
		"minio":      `pgsty/minio:RELEASE\.[0-9TZ-]+@sha256:[0-9a-f]{64}`,
		"minio-init": `pgsty/mc:RELEASE\.[0-9TZ-]+@sha256:[0-9a-f]{64}`,
		"luxir":      `hevlayer/luxir:\d+\.\d+\.\d+`,
		"embed":      `hevlayer/layer-embed:\d+\.\d+\.\d+`,
		"gateway":    `hevlayer/layer-gateway:\d+\.\d+\.\d+`,
	}
	for name, pattern := range images {
		if !regexp.MustCompile(`^\$\{[A-Z_]+:-` + pattern + `\}$`).MatchString(model.Services[name].Image) {
			t.Errorf("%s image %q is not pinned", name, model.Services[name].Image)
		}
	}
	for name, service := range model.Services {
		for _, port := range service.Ports {
			if !strings.HasPrefix(port, "127.0.0.1:") {
				t.Errorf("%s publishes %s beyond loopback", name, port)
			}
		}
	}

	minio, setup, gateway := model.Services["minio"], model.Services["minio-init"], model.Services["gateway"]
	if len(minio.Volumes) != 1 || minio.Volumes[0] != "minio-data:/data" {
		t.Errorf("minio volumes %v", minio.Volumes)
	}
	if got := model.Services["luxir"].Volumes; len(got) != 1 || got[0] != "luxir-data:/data" {
		t.Errorf("luxir volumes %v", got)
	}
	for _, volume := range []string{"minio-data", "luxir-data"} {
		if _, ok := model.Volumes[volume]; !ok {
			t.Errorf("volume %s is not declared", volume)
		}
	}
	if setup.Restart != "no" || setup.DependsOn["minio"].Condition != "service_healthy" ||
		!strings.Contains(strings.Join(setup.Entrypoint, "\n"), `mc mb --ignore-existing "local/$$LAYER_BUCKET"`) {
		t.Errorf("bucket init %+v", setup)
	}
	for service, condition := range map[string]string{
		"minio-init": "service_completed_successfully", "luxir": "service_healthy", "embed": "service_healthy",
	} {
		if got := gateway.DependsOn[service].Condition; got != condition {
			t.Errorf("gateway depends on %s with %q", service, got)
		}
	}
	// Bucket and credentials must resolve to the same values on both sides.
	for key, want := range map[string]string{
		"OBJECT_STORE_URL":          "s3://" + setup.Environment["LAYER_BUCKET"],
		"LAYER_ARCHIVE_URL":         "s3://" + setup.Environment["LAYER_BUCKET"] + "/index",
		"AWS_ACCESS_KEY_ID":         minio.Environment["MINIO_ROOT_USER"],
		"AWS_SECRET_ACCESS_KEY":     minio.Environment["MINIO_ROOT_PASSWORD"],
		"S3_ENDPOINT":               "http://minio:9000",
		"S3_REGION":                 "us-east-1",
		"LAYER_BLOB_STORAGE":        "s3",
		"LAYER_ARCHIVE_ENABLED":     "true",
		"LAYER_ARCHIVE_MODE":        "write-ahead",
		"LAYER_EMBED_URL":           "http://embed:8081",
		"LAYER_TELEMETRY":           "off",
		"TURBOPUFFER_API_KEY":       "${TURBOPUFFER_API_KEY:-}",
		"LAYER_LICENSE":             "${HEVLAYER_LICENSE:-}",
		"LAYER_STORE_JSON":          `${LAYER_STORE_JSON-{"local":{"kind":"luxir","endpoint":{"url":"http://luxir:9400"},"inboundAuth":{"mode":"open"}}}}`,
		"AWS_EC2_METADATA_DISABLED": "true",
	} {
		if got := gateway.Environment[key]; got != want || want == "" {
			t.Errorf("gateway %s=%q want %q", key, got, want)
		}
	}
	if minio.Environment["MINIO_ROOT_PASSWORD"] != "${MINIO_ROOT_PASSWORD:-"+defaultMinIOPassword+"}" {
		t.Error("layer up prints a default MinIO password the stack does not use")
	}
	for _, network := range []string{"storage", "luxir", "embed"} {
		if !model.Networks[network].Internal {
			t.Errorf("network %s must be internal", network)
		}
	}
}

// Renders the stack with the real Compose where it is installed; the schema and
// interpolation are Compose's, which the YAML checks above cannot cover.
func TestEmbeddedComposeRenders(t *testing.T) {
	if err := exec.Command("docker", "compose", "version").Run(); err != nil {
		t.Skip("docker compose is not installed")
	}
	file := filepath.Join(t.TempDir(), "docker-compose.yml")
	if err := os.WriteFile(file, ceCompose, 0o600); err != nil {
		t.Fatal(err)
	}
	render := exec.Command("docker", "compose", "--env-file", os.DevNull, "-f", file, "config", "--format", "json")
	render.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "LAYER_BUCKET=custom"}
	raw, err := render.Output()
	if err != nil {
		t.Fatalf("docker compose config: %v", err)
	}
	var model struct {
		Services map[string]struct{ Environment map[string]*string }
	}
	if err := json.Unmarshal(raw, &model); err != nil {
		t.Fatal(err)
	}
	gateway := model.Services["gateway"].Environment
	if *gateway["OBJECT_STORE_URL"] != "s3://custom" || *gateway["LAYER_ARCHIVE_URL"] != "s3://custom/index" {
		t.Fatalf("bucket override did not reach the gateway: %v", gateway)
	}
	var store map[string]struct{ Kind string }
	if err := json.Unmarshal([]byte(*gateway["LAYER_STORE_JSON"]), &store); err != nil || store["local"].Kind != "luxir" {
		t.Fatalf("store=%v err=%v", store, err)
	}
}
