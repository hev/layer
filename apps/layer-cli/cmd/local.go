package cmd

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/hev/layer/apps/layer-cli/internal/config"
	"github.com/hev/layer/apps/layer-cli/internal/output"
	"github.com/spf13/cobra"
)

// ceCompose is the Community Edition stack, a verbatim copy of
// public/ce/docker-compose.yml: go:embed cannot reach outside this package.
// scripts/sync-cli-mirror.mjs refreshes it and TestEmbeddedComposeMatchesCE
// fails on drift.
//
//go:embed ce/docker-compose.yml
var ceCompose []byte

const (
	defaultUpTimeout     = 2 * time.Minute
	localPollInterval    = 500 * time.Millisecond
	localGatewayLogLines = "20"
	// The Compose file's default MinIO password, safe to print. A password the
	// user chose is never echoed.
	defaultMinIOPassword = "layer-local-dev"
	localQuickstartURL   = "https://hevlayer.com/docs/ce/quickstart"
)

type localStack struct {
	files []string
	args  []string
	env   []string
}

type upReport struct {
	Status       string            `json:"status"`
	GatewayURL   string            `json:"gateway_url"`
	ObjectStore  *localObjectStore `json:"object_store,omitempty"`
	ComposeFiles []string          `json:"compose_files"`

	defaultPassword bool
}

type localObjectStore struct {
	Bucket     string `json:"bucket"`
	Endpoint   string `json:"endpoint,omitempty"`
	ConsoleURL string `json:"console_url,omitempty"`
	User       string `json:"user,omitempty"`
}

type downReport struct {
	Status         string   `json:"status"`
	VolumesRemoved bool     `json:"volumes_removed"`
	ComposeFiles   []string `json:"compose_files"`
}

func newUpCommand(app App, flags *globalFlags) *cobra.Command {
	var files []string
	var timeout time.Duration
	var jsonOutput bool
	cmd := &cobra.Command{
		Use:   "up",
		Short: "Start Layer Community Edition on this machine with Docker",
		Long: `Start the local Community Edition stack: the gateway, Luxir, the CPU embedding
service and MinIO object storage. It needs Docker with Compose, and no account,
license or API key.

The stack's Compose file is built into this command and written to
~/.hevlayer/ce/docker-compose.yml. Put settings such as GATEWAY_PORT in
~/.hevlayer/ce/.env. Pass -f to run your own Compose file instead.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if timeout <= 0 {
				return usagef("--timeout must be greater than zero")
			}
			format, err := app.localFormat(cmd, flags, jsonOutput)
			if err != nil {
				return err
			}
			stack, err := app.localStack(files)
			if err != nil {
				return err
			}
			return stack.up(cmd, format, timeout)
		},
	}
	cmd.Flags().StringArrayVarP(&files, "file", "f", nil, "Compose file to use instead of the built-in stack (repeat to merge)")
	cmd.Flags().DurationVar(&timeout, "timeout", defaultUpTimeout, "How long to wait for gateway health once containers have started")
	cmd.Flags().BoolVar(&jsonOutput, "json", false, "Output the result as JSON")
	return cmd
}

func newDownCommand(app App, flags *globalFlags) *cobra.Command {
	var files []string
	var clean, jsonOutput bool
	cmd := &cobra.Command{
		Use:   "down",
		Short: "Stop the local Community Edition stack",
		Long: `Stop the stack that layer up started. Data stays in Docker volumes and is there
at the next layer up. --clean deletes those volumes, and the data, too.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			format, err := app.localFormat(cmd, flags, jsonOutput)
			if err != nil {
				return err
			}
			stack, err := app.localStack(files)
			if err != nil {
				return err
			}
			return stack.down(cmd, format, clean)
		},
	}
	cmd.Flags().StringArrayVarP(&files, "file", "f", nil, "Compose file passed to layer up (repeat to merge)")
	cmd.Flags().BoolVar(&clean, "clean", false, "Also delete the stack's volumes and all data in them")
	cmd.Flags().BoolVar(&jsonOutput, "json", false, "Output the result as JSON")
	return cmd
}

func (app App) localFormat(cmd *cobra.Command, flags *globalFlags, jsonOutput bool) (string, error) {
	format, err := app.formatWithJSON(cmd, flags, jsonOutput)
	if err != nil {
		return format, err
	}
	if format == output.Names {
		return format, usagef("layer %s supports -o table or json", cmd.Name())
	}
	return format, nil
}

// localStack resolves the Compose files and checks for Docker Compose. With no
// files it writes the embedded stack under ~/.hevlayer/ce, so the command works
// from any directory and never reads a .env that belongs to another project.
func (app App) localStack(files []string) (localStack, error) {
	stack := localStack{args: []string{"compose"}}
	for key, value := range app.opts.Env {
		stack.env = append(stack.env, key+"="+value)
	}
	if len(files) == 0 {
		dir := filepath.Join(filepath.Dir(config.ConfigPath(app.opts.HomeDir)), "ce")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return stack, err
		}
		file := filepath.Join(dir, "docker-compose.yml")
		if err := os.WriteFile(file, ceCompose, 0o600); err != nil {
			return stack, err
		}
		files = []string{file}
		stack.args = append(stack.args, "--project-directory", dir)
	}
	stack.files = files
	for _, file := range files {
		stack.args = append(stack.args, "-f", file)
	}
	if _, err := exec.LookPath("docker"); err != nil {
		return stack, cliError{message: "docker is not installed; install Docker with Compose (https://docs.docker.com/get-docker/) and run this again", code: ExitFailed}
	}
	return stack, nil
}

func (stack localStack) run(ctx context.Context, stdout, stderr io.Writer, args ...string) error {
	return runExternal(ctx, "", stack.env, stdout, stderr, "docker", append(append([]string{}, stack.args...), args...)...)
}

func (stack localStack) capture(ctx context.Context, args ...string) (string, error) {
	var stderr bytes.Buffer
	out, err := captureExternal(ctx, "", stack.env, &stderr, "docker", append(append([]string{}, stack.args...), args...)...)
	if err != nil {
		if detail := strings.TrimSpace(stderr.String()); detail != "" {
			return "", errors.New(detail)
		}
		return "", err
	}
	return strings.TrimSpace(out), nil
}

func (stack localStack) up(cmd *cobra.Command, format string, timeout time.Duration) error {
	ctx, stderr := cmd.Context(), cmd.ErrOrStderr()
	// Compose progress goes to stderr so stdout carries only the result. up -d
	// returns once every service the gateway depends on is healthy or, for the
	// bucket job, finished. The gateway is polled here instead of with --wait,
	// which some Compose releases fail when a one-shot job exits.
	fmt.Fprintln(stderr, "Starting Layer. The first run downloads images and can take a few minutes.")
	if err := stack.run(ctx, stderr, stderr, "up", "-d"); err != nil {
		return fmt.Errorf("could not start the local stack: %w", err)
	}
	gatewayURL, err := stack.waitForGateway(ctx, timeout)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fmt.Fprintln(stderr, "Last gateway log lines:")
		_ = stack.run(ctx, stderr, stderr, "logs", "--no-color", "--tail", localGatewayLogLines, "gateway")
		return fmt.Errorf("gateway was not healthy after %s: %w; the containers are still up, stop them with: %s", timeout, err, stack.command("down"))
	}
	report := upReport{Status: "running", GatewayURL: gatewayURL, ComposeFiles: stack.files}
	if err := stack.describeObjectStore(ctx, &report); err != nil {
		return err
	}
	if format == output.JSON {
		return output.WriteJSON(cmd.OutOrStdout(), report)
	}
	return stack.printUp(cmd.OutOrStdout(), report)
}

// waitForGateway looks the address up on every attempt: a restarting container
// has no published port, and GATEWAY_PORT=0 changes on each start.
func (stack localStack) waitForGateway(ctx context.Context, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	client := http.Client{Timeout: 5 * time.Second}
	for {
		url, err := stack.publishedURL(ctx, "gateway", "8080")
		if err == nil {
			if err = probeHealth(ctx, &client, url+"/health"); err == nil {
				return url, nil
			}
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if time.Now().After(deadline) {
			return "", err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(localPollInterval):
		}
	}
}

func probeHealth(ctx context.Context, client *http.Client, url string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned HTTP %d", url, response.StatusCode)
	}
	return nil
}

func (stack localStack) publishedURL(ctx context.Context, service, port string) (string, error) {
	address, err := stack.capture(ctx, "port", service, port)
	if err != nil {
		return "", err
	}
	// Dual-stack bindings print one address per line.
	address, _, _ = strings.Cut(address, "\n")
	host, published, err := net.SplitHostPort(strings.TrimSpace(address))
	if err != nil || published == "0" {
		return "", fmt.Errorf("service %s does not publish port %s", service, port)
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, published), nil
}

// describeObjectStore reads the resolved Compose model, so .env and -f settings
// are reflected. A custom stack without a MinIO service reports no console.
func (stack localStack) describeObjectStore(ctx context.Context, report *upReport) error {
	raw, err := stack.capture(ctx, "config", "--format", "json")
	if err != nil {
		return fmt.Errorf("read the Compose configuration: %w", err)
	}
	var model struct {
		Services map[string]struct {
			Environment map[string]*string `json:"environment"`
		} `json:"services"`
	}
	if err := json.Unmarshal([]byte(raw), &model); err != nil {
		return fmt.Errorf("read the Compose configuration: %w", err)
	}
	value := func(service, name string) string {
		if found := model.Services[service].Environment[name]; found != nil {
			return *found
		}
		return ""
	}
	location, ok := strings.CutPrefix(value("gateway", "OBJECT_STORE_URL"), "s3://")
	if !ok {
		return nil
	}
	bucket, _, _ := strings.Cut(location, "/")
	report.ObjectStore = &localObjectStore{Bucket: bucket}
	if _, ok := model.Services["minio"]; !ok {
		return nil
	}
	report.ObjectStore.User = value("minio", "MINIO_ROOT_USER")
	report.defaultPassword = value("minio", "MINIO_ROOT_PASSWORD") == defaultMinIOPassword
	// A custom stack may keep MinIO private; omit what is not published.
	report.ObjectStore.Endpoint, _ = stack.publishedURL(ctx, "minio", "9000")
	report.ObjectStore.ConsoleURL, _ = stack.publishedURL(ctx, "minio", "9001")
	return nil
}

func (stack localStack) printUp(out io.Writer, report upReport) error {
	fmt.Fprint(out, "Layer is running.\n\n")
	rows := [][]string{{"Gateway", report.GatewayURL}}
	if store := report.ObjectStore; store != nil {
		rows = append(rows, []string{"Bucket", store.Bucket})
		if store.Endpoint != "" {
			rows = append(rows, []string{"S3 endpoint", store.Endpoint})
		}
		if store.ConsoleURL != "" {
			password := "your MINIO_ROOT_PASSWORD"
			if report.defaultPassword {
				password = defaultMinIOPassword
			}
			rows = append(rows, []string{"MinIO console", fmt.Sprintf("%s (user %s, password %s)", store.ConsoleURL, store.User, password)})
		}
	}
	if err := output.WriteFields(out, rows); err != nil {
		return err
	}
	_, err := fmt.Fprintf(out, `
Next:
  Write and query rows    %s
  Stop, keep data         %s
  Stop, delete data       %s
`, localQuickstartURL, stack.command("down"), stack.command("down --clean"))
	return err
}

// command is the layer command line that acts on this same stack.
func (stack localStack) command(name string) string {
	command := "layer " + name
	// --project-directory marks the built-in stack, which needs no -f.
	if stack.args[1] == "--project-directory" {
		return command
	}
	for _, file := range stack.files {
		command += fmt.Sprintf(" -f %q", file)
	}
	return command
}

func (stack localStack) down(cmd *cobra.Command, format string, clean bool) error {
	args := []string{"down"}
	if clean {
		args = append(args, "--volumes")
	}
	if err := stack.run(cmd.Context(), cmd.ErrOrStderr(), cmd.ErrOrStderr(), args...); err != nil {
		return fmt.Errorf("could not stop the local stack: %w", err)
	}
	if format == output.JSON {
		return output.WriteJSON(cmd.OutOrStdout(), downReport{Status: "stopped", VolumesRemoved: clean, ComposeFiles: stack.files})
	}
	message := "Layer is stopped. Your data is kept; layer up starts it again."
	if clean {
		message = "Layer is stopped and its data is deleted."
	}
	_, err := fmt.Fprintln(cmd.OutOrStdout(), message)
	return err
}
