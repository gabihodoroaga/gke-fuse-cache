package cloudbuild_test

import (
	"os"
	"os/exec"
	"path/filepath"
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

	versionScript, ok := steps["version"]
	if !ok || !strings.Contains(versionScript, "deploy/cloudbuild/calc-version.sh") {
		t.Fatalf("missing or invalid version step in cloudbuild.yaml: %q", versionScript)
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
	if !strings.Contains(srvScript, "--build-arg") || !strings.Contains(srvScript, "VERSION=") || !strings.Contains(srvScript, "COMMIT=") || !strings.Contains(srvScript, ":${VERSION}") && !strings.Contains(srvScript, ":$${VERSION}") {
		t.Fatalf("build-server step missing version/commit build-args or tag: %q", srvScript)
	}

	cliScript, ok := steps["build-client"]
	if !ok || !strings.Contains(cliScript, "deploy/docker/Dockerfile.client") {
		t.Fatalf("missing or invalid build-client step: %q", cliScript)
	}
	if !strings.Contains(cliScript, "--build-arg") || !strings.Contains(cliScript, "VERSION=") || !strings.Contains(cliScript, "COMMIT=") || !strings.Contains(cliScript, ":${VERSION}") && !strings.Contains(cliScript, ":$${VERSION}") {
		t.Fatalf("build-client step missing version/commit build-args or tag: %q", cliScript)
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

func runGitInDir(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	var env []string
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "GIT_") {
			env = append(env, e)
		}
	}
	env = append(env,
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func runCalcVersion(t *testing.T, scriptPath, repoDir string) (string, string) {
	t.Helper()
	cmd := exec.Command("bash", scriptPath, "--format", "env")
	cmd.Dir = repoDir
	var env []string
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "GIT_") && !strings.HasPrefix(e, "SHORT_SHA=") {
			env = append(env, e)
		}
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("calc-version.sh failed: %v\n%s", err, string(out))
	}
	var ver, commit string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			switch k {
			case "VERSION":
				ver = v
			case "COMMIT":
				commit = v
			}
		}
	}
	return ver, commit
}

func TestCalcVersionScript(t *testing.T) {
	scriptPath, err := filepath.Abs("calc-version.sh")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("bash", "-n", scriptPath).CombinedOutput(); err != nil {
		t.Fatalf("bash -n calc-version.sh failed: %v\n%s", err, string(out))
	}

	repo := t.TempDir()
	runGitInDir(t, repo, "init", "-b", "main")

	// No tags yet: 2 commits -> 0.0.2
	runGitInDir(t, repo, "commit", "--allow-empty", "-m", "c1")
	runGitInDir(t, repo, "commit", "--allow-empty", "-m", "c2")
	ver, commit := runCalcVersion(t, scriptPath, repo)
	if ver != "0.0.2" {
		t.Fatalf("no-tag version = %q, want 0.0.2", ver)
	}
	if len(commit) != 7 {
		t.Fatalf("commit len = %d (%q), want 7", len(commit), commit)
	}

	// Tag 1.0.0 at HEAD -> 1.0.0
	runGitInDir(t, repo, "tag", "1.0.0")
	ver, _ = runCalcVersion(t, scriptPath, repo)
	if ver != "1.0.0" {
		t.Fatalf("at-tag version = %q, want 1.0.0", ver)
	}

	// 3 commits after 1.0.0 -> 1.0.3
	runGitInDir(t, repo, "commit", "--allow-empty", "-m", "c3")
	runGitInDir(t, repo, "commit", "--allow-empty", "-m", "c4")
	runGitInDir(t, repo, "commit", "--allow-empty", "-m", "c5")
	ver, _ = runCalcVersion(t, scriptPath, repo)
	if ver != "1.0.3" {
		t.Fatalf("3-commits-after-tag version = %q, want 1.0.3", ver)
	}

	// New lightweight tag 1.1.0 + 2 commits -> 1.1.2
	runGitInDir(t, repo, "tag", "1.1.0")
	runGitInDir(t, repo, "commit", "--allow-empty", "-m", "c6")
	runGitInDir(t, repo, "commit", "--allow-empty", "-m", "c7")
	ver, _ = runCalcVersion(t, scriptPath, repo)
	if ver != "1.1.2" {
		t.Fatalf("2-commits-after-1.1.0 version = %q, want 1.1.2", ver)
	}

	// Annotated tag 2.0.0 + 1 commit -> 2.0.1
	runGitInDir(t, repo, "tag", "-a", "2.0.0", "-m", "release 2.0.0")
	runGitInDir(t, repo, "commit", "--allow-empty", "-m", "c8")
	ver, _ = runCalcVersion(t, scriptPath, repo)
	if ver != "2.0.1" {
		t.Fatalf("1-commit-after-annotated-2.0.0 version = %q, want 2.0.1", ver)
	}
}
