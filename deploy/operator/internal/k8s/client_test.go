package k8s

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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

func TestClient_RejectsPathTraversalAndInvalidNames(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client, err := NewClient(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	badNames := []string{"", "..", ".", "../secrets", "foo/bar", "UPPER", "bad\r\nname", "-leading"}
	for _, bad := range badNames {
		if _, err := client.GetZeroMetricsCluster(ctx, "obs", bad); err == nil {
			t.Fatalf("GetZeroMetricsCluster must reject name %q", bad)
		}
		if _, err := client.GetZeroMetricsCluster(ctx, bad, "prod"); err == nil {
			t.Fatalf("GetZeroMetricsCluster must reject namespace %q", bad)
		}
		if _, err := client.GetStatefulSet(ctx, "obs", bad); err == nil {
			t.Fatalf("GetStatefulSet must reject name %q", bad)
		}
		if _, err := client.GetDeployment(ctx, bad, "prod-insert"); err == nil {
			t.Fatalf("GetDeployment must reject namespace %q", bad)
		}
		if _, err := client.GetService(ctx, "obs", bad); err == nil {
			t.Fatalf("GetService must reject name %q", bad)
		}
		if _, err := client.GetConfigMap(ctx, "obs", bad); err == nil {
			t.Fatalf("GetConfigMap must reject name %q", bad)
		}
		if _, err := client.ListPods(ctx, bad, ""); err == nil {
			t.Fatalf("ListPods must reject namespace %q", bad)
		}
		if bad != "" {
			if _, err := client.ListZeroMetricsClusters(ctx, bad); err == nil {
				t.Fatalf("ListZeroMetricsClusters must reject namespace %q", bad)
			}
			if err := client.WatchZeroMetricsClusters(ctx, bad, "", func(string, *api.ZeroMetricsCluster) error { return nil }); err == nil {
				t.Fatalf("WatchZeroMetricsClusters must reject namespace %q", bad)
			}
		}
	}

	if got := hits.Load(); got != 0 {
		t.Fatalf("expected 0 HTTP requests for invalid/traversal names, got %d", got)
	}
}

func TestClient_TLSDefaultsAndConfigValidation(t *testing.T) {
	c, err := NewClient(Config{BaseURL: "https://k8s.example.local:6443"})
	if err != nil {
		t.Fatal(err)
	}
	rt, ok := c.restClient.Transport.(*http.Transport)
	if !ok || rt.TLSClientConfig == nil {
		t.Fatalf("expected *http.Transport with TLSClientConfig")
	}
	if rt.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("expected MinVersion TLS 1.2, got %v", rt.TLSClientConfig.MinVersion)
	}
	if rt.TLSClientConfig.InsecureSkipVerify {
		t.Fatalf("expected InsecureSkipVerify=false by default")
	}
	if rt.ResponseHeaderTimeout <= 0 {
		t.Fatalf("expected positive ResponseHeaderTimeout on REST transport")
	}
	wt, ok := c.watchClient.Transport.(*http.Transport)
	if !ok || wt.ResponseHeaderTimeout <= 0 {
		t.Fatalf("expected positive ResponseHeaderTimeout on watch transport")
	}

	// Reject half-configured client cert without key, bad URL scheme, and CRLF token.
	if _, err := NewClient(Config{BaseURL: "https://k8s.example.local", ClientCertData: []byte("cert")}); err == nil {
		t.Fatal("expected error when client cert set without client key")
	}
	if _, err := NewClient(Config{BaseURL: "file:///etc/passwd"}); err == nil {
		t.Fatal("expected error for non-http(s) BaseURL")
	}
	if _, err := NewClient(Config{BaseURL: "https://k8s.example.local", BearerToken: "tok\r\nEvil: 1"}); err == nil {
		t.Fatal("expected error for control characters in BearerToken")
	}
}

func TestClient_BoundedResponseBodyPreventsOOM(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		chunk := []byte(strings.Repeat("a", 64*1024))
		// Stream just over MaxAPIResponseBytes (16 MiB + 128 KiB).
		for written := int64(0); written < MaxAPIResponseBytes+128*1024; written += int64(len(chunk)) {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	client, err := NewClient(Config{BaseURL: srv.URL, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.GetZeroMetricsCluster(context.Background(), "obs", "prod")
	if err == nil || !strings.Contains(err.Error(), "exceeded maximum size") {
		t.Fatalf("expected bounded size limit error, got: %v", err)
	}
}

func TestClient_WatchHandlesLargeCROver64KiBAndGracefulCancel(t *testing.T) {
	// Build a valid ZeroMetricsCluster exceeding bufio.Scanner's default 64 KiB buffer (~120 KiB JSON).
	largeMetricLimits := make(map[string]int64, 2500)
	for i := 0; i < 2500; i++ {
		largeMetricLimits[strings.Repeat("m", 32)+"_"+string(rune('a'+(i%26)))+strings.Repeat("0", 4)+string(rune('0'+(i/26)%10))+string(rune('0'+(i/260)%10))+string(rune('0'+(i/2600)%10))] = int64(i + 1)
	}
	largeObj := api.ZeroMetricsCluster{
		TypeMeta: api.TypeMeta{APIVersion: api.APIVersion, Kind: api.Kind},
		Metadata: api.ObjectMeta{Name: "large-cluster", Namespace: "obs", ResourceVersion: "99"},
		Spec: api.ZeroMetricsClusterSpec{
			CardinalityLimits: &api.CardinalityLimitsSpec{
				MetricLimits: largeMetricLimits,
			},
		},
	}
	frameBytes, err := json.Marshal(map[string]any{
		"type":   "MODIFIED",
		"object": largeObj,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(frameBytes) <= 64*1024 {
		t.Fatalf("test fixture must exceed 64 KiB (got %d bytes)", len(frameBytes))
	}

	streamHold := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(append(frameBytes, '\n'))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-streamHold:
		}
	}))
	defer func() {
		close(streamHold)
		srv.Close()
	}()

	client, err := NewClient(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var gotName string
	err = client.WatchZeroMetricsClusters(ctx, "obs", "1", func(eventType string, obj *api.ZeroMetricsCluster) error {
		gotName = obj.Metadata.Name
		// Cancel watch immediately after receiving the >64 KiB CR object.
		cancel()
		return nil
	})
	if gotName != "large-cluster" {
		t.Fatalf("expected large-cluster watch event, got %q (err=%v)", gotName, err)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected clean context cancellation, got: %v", err)
	}
}
