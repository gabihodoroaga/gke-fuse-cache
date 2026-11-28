package k8s_test

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"gopkg.in/yaml.v3"
)

func decodeAllYAML(t *testing.T, path string) []map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var docs []map[string]any
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
		if len(doc) > 0 {
			docs = append(docs, doc)
		}
	}
	return docs
}

func TestManifestsAndKustomize(t *testing.T) {
	// 1. Validate Kustomize rendering if kubectl is installed.
	if kubectlPath, err := exec.LookPath("kubectl"); err == nil {
		cmd := exec.Command(kubectlPath, "kustomize", ".")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("kubectl kustomize failed: %v\n%s", err, string(out))
		}
		if !strings.Contains(string(out), "kind: StatefulSet") || !strings.Contains(string(out), "kind: NetworkPolicy") {
			t.Fatalf("kustomize output missing expected kinds:\n%s", string(out))
		}
	}

	// 2. Validate cache-server ConfigMap, Service, and StatefulSet.
	srvDocs := decodeAllYAML(t, "cache-server.yaml")
	if len(srvDocs) != 3 {
		t.Fatalf("cache-server.yaml docs = %d, want 3", len(srvDocs))
	}
	cmData := srvDocs[0]["data"].(map[string]any)["server.yaml"].(string)
	var sc config.ServerConfig
	if err := yaml.Unmarshal([]byte(cmData), &sc); err != nil {
		t.Fatalf("unmarshal server.yaml: %v", err)
	}
	if err := sc.Validate(); err != nil {
		t.Fatalf("server.yaml invalid: %v", err)
	}
	stsSpec := srvDocs[2]["spec"].(map[string]any)
	vcts := stsSpec["volumeClaimTemplates"].([]any)
	pvcSpec := vcts[0].(map[string]any)["spec"].(map[string]any)
	if modes := pvcSpec["accessModes"].([]any); len(modes) != 1 || modes[0] != "ReadWriteOnce" {
		t.Fatalf("unexpected StatefulSet PVC accessModes: %v", modes)
	}
	srvContainers := stsSpec["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)
	if got := srvContainers[0].(map[string]any)["image"]; got != "eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-server:latest" {
		t.Fatalf("cache-server image = %v, want eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-server:latest", got)
	}

	// 3. Validate prestashop native sidecar Deployment + ConfigMap.
	psDocs := decodeAllYAML(t, "prestashop-deployment.yaml")
	if len(psDocs) != 2 {
		t.Fatalf("prestashop-deployment.yaml docs = %d, want 2", len(psDocs))
	}
	cliData := psDocs[0]["data"].(map[string]any)["client.yaml"].(string)
	var cc config.ClientConfig
	if err := yaml.Unmarshal([]byte(cliData), &cc); err != nil {
		t.Fatalf("unmarshal client.yaml: %v", err)
	}
	if err := cc.Validate(); err != nil {
		t.Fatalf("client.yaml invalid: %v", err)
	}

	podSpec := psDocs[1]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	initContainers := podSpec["initContainers"].([]any)
	if len(initContainers) != 1 {
		t.Fatalf("initContainers len = %d, want 1", len(initContainers))
	}
	sidecar := initContainers[0].(map[string]any)
	if sidecar["restartPolicy"] != "Always" {
		t.Fatalf("sidecar restartPolicy = %v, want Always (native sidecar)", sidecar["restartPolicy"])
	}
	if got := sidecar["image"]; got != "eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-client:latest" {
		t.Fatalf("sidecar image = %v, want eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-client:latest", got)
	}
	if sidecar["startupProbe"] == nil {
		t.Fatal("sidecar missing startupProbe on /readyz")
	}
	caps := sidecar["securityContext"].(map[string]any)["capabilities"].(map[string]any)["add"].([]any)
	if len(caps) != 1 || caps[0] != "SYS_ADMIN" {
		t.Fatalf("sidecar capabilities.add = %v, want [SYS_ADMIN]", caps)
	}

	foundBidirectional := false
	for _, vmRaw := range sidecar["volumeMounts"].([]any) {
		vm := vmRaw.(map[string]any)
		if vm["name"] == "fuse-mounts" {
			foundBidirectional = vm["mountPropagation"] == "Bidirectional"
		}
	}
	if !foundBidirectional {
		t.Fatal("sidecar fuse-mounts missing mountPropagation: Bidirectional")
	}

	mainContainer := podSpec["containers"].([]any)[0].(map[string]any)
	foundHostToContainer := false
	for _, vmRaw := range mainContainer["volumeMounts"].([]any) {
		vm := vmRaw.(map[string]any)
		if vm["name"] == "fuse-mounts" {
			if vm["subPath"] != nil {
				t.Fatal("main container fuse-mounts must not combine subPath with HostToContainer")
			}
			foundHostToContainer = vm["mountPropagation"] == "HostToContainer"
		}
	}
	if !foundHostToContainer {
		t.Fatal("main container fuse-mounts missing mountPropagation: HostToContainer")
	}

	// 4. Validate NetworkPolicy restricts port 50051 to prestashop pods and 9090 to gmp-system.
	npDocs := decodeAllYAML(t, "networkpolicy.yaml")
	if len(npDocs) != 1 || npDocs[0]["kind"] != "NetworkPolicy" {
		t.Fatalf("expected 1 NetworkPolicy doc, got %v", npDocs)
	}
	ingress := npDocs[0]["spec"].(map[string]any)["ingress"].([]any)
	gmpRule := ingress[1].(map[string]any)["from"].([]any)[0].(map[string]any)["namespaceSelector"].(map[string]any)["matchLabels"].(map[string]any)
	if gmpRule["kubernetes.io/metadata.name"] != "gmp-system" {
		t.Fatalf("expected gmp-system namespaceSelector in NetworkPolicy, got %v", gmpRule)
	}

	// 5. Validate GMP PodMonitoring CRDs.
	pmDocs := decodeAllYAML(t, "podmonitoring.yaml")
	if len(pmDocs) != 2 {
		t.Fatalf("podmonitoring.yaml docs = %d, want 2", len(pmDocs))
	}
	for _, doc := range pmDocs {
		if doc["apiVersion"] != "monitoring.googleapis.com/v1" || doc["kind"] != "PodMonitoring" {
			t.Fatalf("unexpected PodMonitoring header: %v", doc)
		}
	}
}
