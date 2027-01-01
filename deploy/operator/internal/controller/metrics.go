package controller

import (
	"fmt"
	"net/http"
	"sync/atomic"
)

// Metrics tracks operator health, readiness, and Prometheus counters safely across goroutines.
type Metrics struct {
	reconcilesTotal      atomic.Uint64
	reconcileErrorsTotal atomic.Uint64
	hotReloadsTotal      atomic.Uint64
	scaleOutOpsTotal     atomic.Uint64
	scaleInOpsTotal      atomic.Uint64
	ready                atomic.Bool
}

// NewMetrics creates a zero-initialized operator Metrics registry.
func NewMetrics() *Metrics {
	return &Metrics{}
}

func (m *Metrics) IncReconciles()      { m.reconcilesTotal.Add(1) }
func (m *Metrics) IncReconcileErrors() { m.reconcileErrorsTotal.Add(1) }
func (m *Metrics) IncHotReloads()      { m.hotReloadsTotal.Add(1) }
func (m *Metrics) IncScaleOut()        { m.scaleOutOpsTotal.Add(1) }
func (m *Metrics) IncScaleIn()         { m.scaleInOpsTotal.Add(1) }

func (m *Metrics) SetReady(v bool) { m.ready.Store(v) }
func (m *Metrics) IsReady() bool   { return m.ready.Load() }

func (m *Metrics) ReconcilesTotal() uint64      { return m.reconcilesTotal.Load() }
func (m *Metrics) ReconcileErrorsTotal() uint64 { return m.reconcileErrorsTotal.Load() }
func (m *Metrics) HotReloadsTotal() uint64      { return m.hotReloadsTotal.Load() }
func (m *Metrics) ScaleOutOpsTotal() uint64     { return m.scaleOutOpsTotal.Load() }
func (m *Metrics) ScaleInOpsTotal() uint64      { return m.scaleInOpsTotal.Load() }

// Handler returns an http.Handler serving /healthz, /readyz, and Prometheus /metrics.
func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if !m.IsReady() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, "# HELP zm_operator_reconciles_total Total number of ZeroMetricsCluster reconciliations attempted.\n")
		fmt.Fprintf(w, "# TYPE zm_operator_reconciles_total counter\n")
		fmt.Fprintf(w, "zm_operator_reconciles_total %d\n", m.reconcilesTotal.Load())

		fmt.Fprintf(w, "# HELP zm_operator_reconcile_errors_total Total number of ZeroMetricsCluster reconciliation errors.\n")
		fmt.Fprintf(w, "# TYPE zm_operator_reconcile_errors_total counter\n")
		fmt.Fprintf(w, "zm_operator_reconcile_errors_total %d\n", m.reconcileErrorsTotal.Load())

		fmt.Fprintf(w, "# HELP zm_operator_hot_reloads_total Total number of successful live HTTP config hot-reloads.\n")
		fmt.Fprintf(w, "# TYPE zm_operator_hot_reloads_total counter\n")
		fmt.Fprintf(w, "zm_operator_hot_reloads_total %d\n", m.hotReloadsTotal.Load())

		fmt.Fprintf(w, "# HELP zm_operator_scale_operations_total Total number of completed storage scale operations.\n")
		fmt.Fprintf(w, "# TYPE zm_operator_scale_operations_total counter\n")
		fmt.Fprintf(w, "zm_operator_scale_operations_total{direction=\"scale_out\"} %d\n", m.scaleOutOpsTotal.Load())
		fmt.Fprintf(w, "zm_operator_scale_operations_total{direction=\"scale_in\"} %d\n", m.scaleInOpsTotal.Load())
	})
	return mux
}
