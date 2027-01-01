package k8s

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/samuelsupe/zerometrics/deploy/operator/internal/api"
)

func TestLoadKubeconfig_YAMLAndJSON(t *testing.T) {
	dir := t.TempDir()

	yamlPath := filepath.Join(dir, "kubeconfig.yaml")
	yamlContent := `
apiVersion: v1
kind: Config
current-context: prod-ctx
clusters:
  - name: prod-cluster
    cluster:
      server: https://10.0.0.1:6443
      insecure-skip-tls-verify: true
contexts:
  - name: prod-ctx
    context:
      cluster: prod-cluster
      user: prod-user
users:
  - name: prod-user
    user:
      token: "secret-bearer-token"
`
	if err := os.WriteFile(yamlPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadKubeconfig(yamlPath)
	if err != nil {
		t.Fatalf("LoadKubeconfig YAML failed: %v", err)
	}
	if cfg.BaseURL != "https://10.0.0.1:6443" || cfg.BearerToken != "secret-bearer-token" || !cfg.InsecureSkipVerify {
		t.Fatalf("unexpected YAML kubeconfig parsed: %+v", cfg)
	}

	jsonPath := filepath.Join(dir, "kubeconfig.json")
	jsonContent := `{"current-context":"c1","clusters":[{"name":"cl1","cluster":{"server":"http://127.0.0.1:8001"}}],"contexts":[{"name":"c1","context":{"cluster":"cl1","user":"u1"}}],"users":[{"name":"u1","user":{"token":"tok-json"}}]}`
	if err := os.WriteFile(jsonPath, []byte(jsonContent), 0o600); err != nil {
		t.Fatal(err)
	}
	jcfg, err := LoadKubeconfig(jsonPath)
	if err != nil {
		t.Fatalf("LoadKubeconfig JSON failed: %v", err)
	}
	if jcfg.BaseURL != "http://127.0.0.1:8001" || jcfg.BearerToken != "tok-json" {
		t.Fatalf("unexpected JSON kubeconfig parsed: %+v", jcfg)
	}
}

func TestClient_WatchAndBearerToken(t *testing.T) {
	var seenAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth = r.Header.Get("Authorization")
		if r.URL.Query().Get("watch") == "true" {
			w.Header().Set("Content-Type", "application/json")
			enc := json.NewEncoder(w)
			_ = enc.Encode(map[string]any{
				"type": "ADDED",
				"object": api.ZeroMetricsCluster{
					TypeMeta: api.TypeMeta{APIVersion: api.APIVersion, Kind: api.Kind},
					Metadata: api.ObjectMeta{Name: "demo", Namespace: "obs", ResourceVersion: "11"},
				},
			})
			_ = enc.Encode(map[string]any{
				"type": "BOOKMARK",
				"object": map[string]any{
					"metadata": map[string]any{"resourceVersion": "12"},
				},
			})
			_ = enc.Encode(map[string]any{
				"type": "MODIFIED",
				"object": api.ZeroMetricsCluster{
					TypeMeta: api.TypeMeta{APIVersion: api.APIVersion, Kind: api.Kind},
					Metadata: api.ObjectMeta{Name: "demo", Namespace: "obs", ResourceVersion: "13"},
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(api.K8sStatus{Status: "Failure", Reason: "NotFound", Message: "missing", Code: 404})
	}))
	defer srv.Close()

	client, err := NewClient(Config{BaseURL: srv.URL, BearerToken: "unit-tok"})
	if err != nil {
		t.Fatal(err)
	}

	var events []string
	err = client.WatchZeroMetricsClusters(context.Background(), "obs", "10", func(eventType string, obj *api.ZeroMetricsCluster) error {
		events = append(events, eventType+":"+obj.Metadata.Name+":"+obj.Metadata.ResourceVersion)
		return nil
	})
	if err != nil {
		t.Fatalf("WatchZeroMetricsClusters failed: %v", err)
	}
	if seenAuth != "Bearer unit-tok" {
		t.Fatalf("expected Bearer unit-tok header, got %q", seenAuth)
	}
	if len(events) != 2 || events[0] != "ADDED:demo:11" || events[1] != "MODIFIED:demo:13" {
		t.Fatalf("unexpected watch events: %v", events)
	}

	_, err = client.GetZeroMetricsCluster(context.Background(), "obs", "nope")
	if !IsNotFound(err) {
		t.Fatalf("expected IsNotFound(err)=true, got %v", err)
	}
}

func TestNewClientFromEnv_K8SAPIURLAndPatch(t *testing.T) {
	var seenMethod, seenPath, seenContentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod = r.Method
		seenPath = r.URL.Path
		seenContentType = r.Header.Get("Content-Type")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(api.ZeroMetricsCluster{
			Metadata: api.ObjectMeta{Name: "c1", Namespace: "ns1"},
			Status:   api.ZeroMetricsClusterStatus{Phase: api.PhaseReady},
		})
	}))
	defer srv.Close()

	t.Setenv("K8S_API_URL", srv.URL)
	t.Setenv("K8S_BEARER_TOKEN", "env-token")

	client, err := NewClientFromEnv()
	if err != nil {
		t.Fatalf("NewClientFromEnv failed: %v", err)
	}
	out, err := client.PatchZeroMetricsClusterStatus(context.Background(), "ns1", "c1", api.ZeroMetricsClusterStatus{Phase: api.PhaseReady})
	if err != nil {
		t.Fatalf("PatchZeroMetricsClusterStatus failed: %v", err)
	}
	if seenMethod != http.MethodPatch || seenContentType != "application/merge-patch+json" {
		t.Fatalf("unexpected patch request: method=%q ct=%q path=%q", seenMethod, seenContentType, seenPath)
	}
	if out.Status.Phase != api.PhaseReady {
		t.Fatalf("unexpected patched status: %+v", out.Status)
	}
}
