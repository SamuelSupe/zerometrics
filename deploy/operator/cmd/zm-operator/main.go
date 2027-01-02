package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/samuelsupe/zerometrics/deploy/operator/internal/api"
	"github.com/samuelsupe/zerometrics/deploy/operator/internal/controller"
	"github.com/samuelsupe/zerometrics/deploy/operator/internal/k8s"
)

func main() {
	var (
		metricsAddr         string
		watchNamespace      string
		reconcileInterval   time.Duration
		reshardPollInterval time.Duration
		logLevel            string
	)

	flag.StringVar(&metricsAddr, "metrics-addr", envOrDefault("METRICS_ADDR", ":8080"), "HTTP listen address for /healthz, /readyz, and /metrics")
	flag.StringVar(&watchNamespace, "namespace", os.Getenv("WATCH_NAMESPACE"), "Namespace to watch (empty watches all namespaces)")
	flag.DurationVar(&reconcileInterval, "reconcile-interval", durationEnvOrDefault("RECONCILE_INTERVAL", 15*time.Second), "Periodic full reconciliation resync interval")
	flag.DurationVar(&reshardPollInterval, "reshard-poll-interval", durationEnvOrDefault("RESHARD_POLL_INTERVAL", 5*time.Second), "Interval between reshard status polls")
	flag.StringVar(&logLevel, "log-level", envOrDefault("LOG_LEVEL", "info"), "Structured log level (debug, info, warn, error)")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: parseLogLevel(logLevel)}))

	if reconcileInterval <= 0 {
		logger.Warn("non-positive reconcile-interval provided; falling back to default 15s", "value", reconcileInterval)
		reconcileInterval = 15 * time.Second
	}
	if reshardPollInterval <= 0 {
		logger.Warn("non-positive reshard-poll-interval provided; falling back to default 5s", "value", reshardPollInterval)
		reshardPollInterval = 5 * time.Second
	}
	watchNamespace = strings.TrimSpace(watchNamespace)
	if watchNamespace != "" && !api.IsValidDNS1123Label(watchNamespace) {
		logger.Error("invalid WATCH_NAMESPACE; must be a valid Kubernetes DNS-1123 label", "namespace", watchNamespace)
		os.Exit(1)
	}

	client, err := k8s.NewClientFromEnv()
	if err != nil {
		logger.Error("failed to initialize Kubernetes client", "error", err)
		os.Exit(1)
	}

	metrics := controller.NewMetrics()
	reconciler := controller.NewReconciler(client, metrics, logger)
	reconciler.ReshardPollInterval = reshardPollInterval

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{
		Addr:              metricsAddr,
		Handler:           metrics.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		logger.Info("starting operator HTTP health/metrics server", "addr", metricsAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server exited with error", "error", err)
			stop()
		}
	}()

	logger.Info("starting ZeroMetrics Kubernetes Operator",
		"namespace", watchNamespace,
		"reconcile_interval", reconcileInterval.String(),
		"reshard_poll_interval", reshardPollInterval.String(),
	)

	runOperatorLoop(ctx, client, reconciler, metrics, logger, watchNamespace, reconcileInterval)

	metrics.SetReady(false)
	logger.Info("shutting down ZeroMetrics Operator")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_ = srv.Shutdown(shutdownCtx)
	cancel()
	<-srvDone
}

func runOperatorLoop(
	ctx context.Context,
	client controller.K8sClient,
	reconciler *controller.Reconciler,
	metrics *controller.Metrics,
	logger *slog.Logger,
	watchNamespace string,
	reconcileInterval time.Duration,
) {
	if reconcileInterval <= 0 {
		reconcileInterval = 15 * time.Second
	}

	// Perform initial list & reconcile before signaling readiness.
	var resourceVersion string
	if list, err := client.ListZeroMetricsClusters(ctx, watchNamespace); err != nil {
		logger.Warn("initial ZeroMetricsCluster list failed; continuing with resync loop", "error", err)
	} else {
		resourceVersion = list.Metadata.ResourceVersion
		for i := range list.Items {
			if ctx.Err() != nil {
				return
			}
			item := list.Items[i]
			if _, err := reconciler.Reconcile(ctx, item.Metadata.Namespace, item.Metadata.Name); err != nil && ctx.Err() == nil {
				logger.Error("initial reconcile failed", "namespace", item.Metadata.Namespace, "name", item.Metadata.Name, "error", err)
			}
		}
	}
	metrics.SetReady(true)

	// Run watch loop concurrently with periodic resync ticker.
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		rv := resourceVersion
		for ctx.Err() == nil {
			err := client.WatchZeroMetricsClusters(ctx, watchNamespace, rv, func(eventType string, obj *api.ZeroMetricsCluster) error {
				if obj.Metadata.ResourceVersion != "" {
					rv = obj.Metadata.ResourceVersion
				}
				if eventType == "DELETED" {
					logger.Info("observed ZeroMetricsCluster deletion", "namespace", obj.Metadata.Namespace, "name", obj.Metadata.Name)
					return nil
				}
				if _, recErr := reconciler.Reconcile(ctx, obj.Metadata.Namespace, obj.Metadata.Name); recErr != nil && ctx.Err() == nil {
					logger.Error("watch-triggered reconcile failed", "event", eventType, "namespace", obj.Metadata.Namespace, "name", obj.Metadata.Name, "error", recErr)
				}
				return nil
			})
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				logger.Warn("watch stream closed; refreshing resourceVersion", "error", err)
				rv = ""
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			if list, listErr := client.ListZeroMetricsClusters(ctx, watchNamespace); listErr == nil {
				rv = list.Metadata.ResourceVersion
			}
		}
	}()

	ticker := time.NewTicker(reconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			<-watchDone
			return
		case <-ticker.C:
			if err := reconciler.ReconcileAll(ctx, watchNamespace); err != nil && ctx.Err() == nil {
				logger.Warn("periodic resync encountered errors", "error", err)
			}
		}
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func durationEnvOrDefault(key string, def time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return def
}

func parseLogLevel(raw string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
