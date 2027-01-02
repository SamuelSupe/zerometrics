package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/samuelsupe/zerometrics/deploy/operator/internal/api"
	"github.com/samuelsupe/zerometrics/deploy/operator/internal/controller"
	"github.com/samuelsupe/zerometrics/deploy/operator/internal/k8s"
)

func TestRunOperatorLoop_ConcurrentWatchAndResyncGracefulShutdown(t *testing.T) {
	var watchStarted atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			watchStarted.Store(true)
			w.WriteHeader(http.StatusOK)
			enc := json.NewEncoder(w)
			_ = enc.Encode(map[string]any{
				"type": "MODIFIED",
				"object": api.ZeroMetricsCluster{
					TypeMeta: api.TypeMeta{APIVersion: api.APIVersion, Kind: api.Kind},
					Metadata: api.ObjectMeta{Name: "demo", Namespace: "obs", ResourceVersion: "2"},
				},
			})
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			<-r.Context().Done()
			return
		}
		if r.URL.Path == "/apis/zerometrics.io/v1alpha1/namespaces/obs/zerometricsclusters" {
			_ = json.NewEncoder(w).Encode(api.ZeroMetricsClusterList{
				TypeMeta: api.TypeMeta{APIVersion: api.APIVersion, Kind: api.ListKind},
				Metadata: api.ListMeta{ResourceVersion: "1"},
				Items: []api.ZeroMetricsCluster{
					{
						TypeMeta: api.TypeMeta{APIVersion: api.APIVersion, Kind: api.Kind},
						Metadata: api.ObjectMeta{Name: "demo", Namespace: "obs", ResourceVersion: "1"},
					},
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(api.K8sStatus{Status: "Failure", Reason: "NotFound", Code: 404})
	}))
	defer srv.Close()

	client, err := k8s.NewClient(k8s.Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	metrics := controller.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reconciler := controller.NewReconciler(client, metrics, logger)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runOperatorLoop(ctx, client, reconciler, metrics, logger, "obs", 15*time.Millisecond)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if watchStarted.Load() && metrics.IsReady() && metrics.ReconcilesTotal() >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !metrics.IsReady() {
		cancel()
		t.Fatal("expected operator metrics to become ready")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("runOperatorLoop did not shut down gracefully after context cancel")
	}
}
