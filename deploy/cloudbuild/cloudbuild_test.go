package cloudbuild_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type cloudBuildFile struct {
	Substitutions map[string]string `yaml:"substitutions"`
	Steps         []struct {
		ID         string   `yaml:"id"`
		Name       string   `yaml:"name"`
		Entrypoint string   `yaml:"entrypoint"`
		WaitFor    []string `yaml:"waitFor"`
		Args       []string `yaml:"args"`
	} `yaml:"steps"`
	Images  []string          `yaml:"images"`
	Timeout string            `yaml:"timeout"`
	Options map[string]string `yaml:"options"`
}

func TestCloudBuildYAML(t *testing.T) {
	raw, err := os.ReadFile("../../cloudbuild.yaml")
	if err != nil {
		t.Fatalf("read cloudbuild.yaml: %v", err)
	}

	var cb cloudBuildFile
	if err := yaml.Unmarshal(raw, &cb); err != nil {
		t.Fatalf("unmarshal cloudbuild.yaml: %v", err)
	}

	const wantServer = "eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-server"
	const wantClient = "eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-client"

	if got := cb.Substitutions["_SERVER_IMAGE"]; got != wantServer {
		t.Fatalf("_SERVER_IMAGE = %q, want %q", got, wantServer)
	}
	if got := cb.Substitutions["_CLIENT_IMAGE"]; got != wantClient {
		t.Fatalf("_CLIENT_IMAGE = %q, want %q", got, wantClient)
	}
	if got := cb.Options["logging"]; got != "CLOUD_LOGGING_ONLY" {
		t.Fatalf("options.logging = %q, want CLOUD_LOGGING_ONLY", got)
	}

	steps := make(map[string]string, len(cb.Steps))
	for _, st := range cb.Steps {
		steps[st.ID] = strings.Join(st.Args, "\n")
	}

	testScript, ok := steps["test"]
	if !ok {
		t.Fatal("missing 'test' step in cloudbuild.yaml")
	}
	if strings.Contains(testScript, "./test/fuse_e2e") {
		t.Fatal("cloudbuild test step must not run privileged fuse_e2e tests")
	}
	if !strings.Contains(testScript, "./api/... ./internal/... ./deploy/...") {
		t.Fatalf("cloudbuild test step missing expected packages: %s", testScript)
	}

	srvScript, ok := steps["build-server"]
	if !ok || !strings.Contains(srvScript, "deploy/docker/Dockerfile.server") {
		t.Fatalf("missing or invalid build-server step: %q", srvScript)
	}

	cliScript, ok := steps["build-client"]
	if !ok || !strings.Contains(cliScript, "deploy/docker/Dockerfile.client") {
		t.Fatalf("missing or invalid build-client step: %q", cliScript)
	}
}

func TestCreateTriggerScript(t *testing.T) {
	syntaxCmd := exec.Command("bash", "-n", "create-trigger.sh")
	if out, err := syntaxCmd.CombinedOutput(); err != nil {
		t.Fatalf("bash -n create-trigger.sh failed: %v\n%s", err, string(out))
	}

	dryCmd := exec.Command("bash", "create-trigger.sh", "--dry-run")
	out, err := dryCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("create-trigger.sh --dry-run failed: %v\n%s", err, string(out))
	}
	got := string(out)
	for _, want := range []string{
		"gcloud builds triggers create cloud-source-repositories",
		"--project=aparaturafiscala-178410",
		"--repo=gke-fuse-cache",
		"--branch-pattern=\\^main\\$",
		"--build-config=cloudbuild.yaml",
		"eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-server",
		"eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-client",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("dry-run output missing %q:\n%s", want, got)
		}
	}
}
