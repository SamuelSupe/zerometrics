package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/samuelsupe/zerometrics/deploy/operator/internal/api"
	"github.com/samuelsupe/zerometrics/deploy/operator/internal/k8s"
)

// MaxPodResponseBytes caps HTTP response reads from ZeroMetrics pods (/-/reload,
// /api/v1/admin/cluster/scale, /api/v1/status/cluster) to prevent OOM from rogue peers.
const MaxPodResponseBytes int64 = 1 << 20 // 1 MiB

type reshardTerminalError struct {
	msg string
}

func (e *reshardTerminalError) Error() string { return e.msg }

type clusterLockEntry struct {
	ch   chan struct{}
	refs int
}

// K8sClient defines the Kubernetes API surface used by Reconciler.
type K8sClient interface {
	GetZeroMetricsCluster(ctx context.Context, ns, name string) (*api.ZeroMetricsCluster, error)
	ListZeroMetricsClusters(ctx context.Context, ns string) (*api.ZeroMetricsClusterList, error)
	WatchZeroMetricsClusters(ctx context.Context, ns, resourceVersion string, onEvent func(eventType string, obj *api.ZeroMetricsCluster) error) error
	UpdateZeroMetricsClusterStatus(ctx context.Context, cluster *api.ZeroMetricsCluster) (*api.ZeroMetricsCluster, error)

	GetStatefulSet(ctx context.Context, ns, name string) (*api.StatefulSet, error)
	CreateStatefulSet(ctx context.Context, sts *api.StatefulSet) (*api.StatefulSet, error)
	UpdateStatefulSet(ctx context.Context, sts *api.StatefulSet) (*api.StatefulSet, error)

	GetDeployment(ctx context.Context, ns, name string) (*api.Deployment, error)
	CreateDeployment(ctx context.Context, dep *api.Deployment) (*api.Deployment, error)
	UpdateDeployment(ctx context.Context, dep *api.Deployment) (*api.Deployment, error)

	GetService(ctx context.Context, ns, name string) (*api.Service, error)
	CreateService(ctx context.Context, svc *api.Service) (*api.Service, error)
	UpdateService(ctx context.Context, svc *api.Service) (*api.Service, error)

	GetConfigMap(ctx context.Context, ns, name string) (*api.ConfigMap, error)
	CreateConfigMap(ctx context.Context, cm *api.ConfigMap) (*api.ConfigMap, error)
	UpdateConfigMap(ctx context.Context, cm *api.ConfigMap) (*api.ConfigMap, error)

	ListPods(ctx context.Context, ns, labelSelector string) (*api.PodList, error)
	CreateEvent(ctx context.Context, ev *api.Event) (*api.Event, error)
}

// Result informs the controller loop whether reconciliation should be requeued early.
type Result struct {
	RequeueAfter time.Duration
}

// ScaleRequest is sent to ZeroMetrics POST /api/v1/admin/cluster/scale.
type ScaleRequest struct {
	Action string      `json:"action"`
	Nodes  []ScaleNode `json:"nodes"`
}

// ScaleResponse parses responses from POST /api/v1/admin/cluster/scale.
type ScaleResponse struct {
	OperationID string `json:"operation_id,omitempty"`
	Phase       string `json:"phase,omitempty"`
	Message     string `json:"message,omitempty"`
}

// ClusterReshardInfo models the reshard object returned by GET /api/v1/status/cluster.
type ClusterReshardInfo struct {
	Phase              string `json:"phase"`
	OperationID        string `json:"operation_id,omitempty"`
	TotalSlotMoves     int64  `json:"total_slot_moves,omitempty"`
	CompletedSlotMoves int64  `json:"completed_slot_moves,omitempty"`
	BytesMigrated      int64  `json:"bytes_migrated,omitempty"`
	LastError          string `json:"last_error,omitempty"`
}

// Reconciler drives ZeroMetricsCluster resources toward their desired Kubernetes and cluster state.
type Reconciler struct {
	K8s                 K8sClient
	HTTPClient          *http.Client
	Metrics             *Metrics
	Logger              *slog.Logger
	AdminEndpointFunc   func(cluster *api.ZeroMetricsCluster) string
	PodReloadURLFunc    func(cluster *api.ZeroMetricsCluster, pod api.Pod, endpointPath string) string
	ReshardPollInterval time.Duration
	MaxReshardPolls     int
	Now                 func() time.Time

	defaultClientOnce sync.Once
	defaultClient     *http.Client

	lockMu            sync.Mutex
	clusterLocks      map[string]*clusterLockEntry
	prevCompletedOpID map[string]string
}

func newDefaultHTTPClient() *http.Client {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   15 * time.Second,
	}
}

// NewReconciler creates a Reconciler with sensible production defaults.
func NewReconciler(client K8sClient, metrics *Metrics, logger *slog.Logger) *Reconciler {
	if metrics == nil {
		metrics = NewMetrics()
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Reconciler{
		K8s:                 client,
		HTTPClient:          newDefaultHTTPClient(),
		Metrics:             metrics,
		Logger:              logger,
		ReshardPollInterval: 5 * time.Second,
		MaxReshardPolls:     1,
		Now:                 time.Now,
	}
}

func (r *Reconciler) lockCluster(ctx context.Context, key string) (func(), error) {
	r.lockMu.Lock()
	if r.clusterLocks == nil {
		r.clusterLocks = make(map[string]*clusterLockEntry)
	}
	entry, ok := r.clusterLocks[key]
	if !ok {
		entry = &clusterLockEntry{ch: make(chan struct{}, 1)}
		r.clusterLocks[key] = entry
	}
	entry.refs++
	r.lockMu.Unlock()

	select {
	case entry.ch <- struct{}{}:
		return func() {
			<-entry.ch
			r.lockMu.Lock()
			entry.refs--
			if entry.refs == 0 && r.clusterLocks[key] == entry {
				delete(r.clusterLocks, key)
			}
			r.lockMu.Unlock()
		}, nil
	case <-ctx.Done():
		r.lockMu.Lock()
		entry.refs--
		if entry.refs == 0 && r.clusterLocks[key] == entry {
			delete(r.clusterLocks, key)
		}
		r.lockMu.Unlock()
		return nil, ctx.Err()
	}
}

func (r *Reconciler) setPrevCompletedOpID(key, opID string) {
	r.lockMu.Lock()
	defer r.lockMu.Unlock()
	if r.prevCompletedOpID == nil {
		r.prevCompletedOpID = make(map[string]string)
	}
	if opID == "" {
		delete(r.prevCompletedOpID, key)
	} else {
		r.prevCompletedOpID[key] = opID
	}
}

func (r *Reconciler) getPrevCompletedOpID(key string) string {
	r.lockMu.Lock()
	defer r.lockMu.Unlock()
	return r.prevCompletedOpID[key]
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Reconciler) pollInterval() time.Duration {
	if r.ReshardPollInterval > 0 {
		return r.ReshardPollInterval
	}
	return 5 * time.Second
}

func (r *Reconciler) maxPolls() int {
	if r.MaxReshardPolls > 0 {
		return r.MaxReshardPolls
	}
	return 1
}

func (r *Reconciler) httpClient() *http.Client {
	if r.HTTPClient != nil {
		return r.HTTPClient
	}
	r.defaultClientOnce.Do(func() {
		r.defaultClient = newDefaultHTTPClient()
	})
	return r.defaultClient
}

func readLimitedPodBody(body io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("pod HTTP response exceeded maximum size of %d bytes", limit)
	}
	return b, nil
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

func (r *Reconciler) adminEndpoint(cluster *api.ZeroMetricsCluster) string {
	if r.AdminEndpointFunc != nil {
		return strings.TrimRight(r.AdminEndpointFunc(cluster), "/")
	}
	ns := cluster.Metadata.Namespace
	if ns == "" {
		ns = "default"
	}
	pod0 := StoragePodName(cluster.Metadata.Name, 0)
	return fmt.Sprintf("http://%s.%s.%s.svc.cluster.local:%d", pod0, headlessServiceName(cluster.Metadata.Name), ns, api.StorageHTTPPort)
}

func (r *Reconciler) podReloadURL(cluster *api.ZeroMetricsCluster, pod api.Pod, endpointPath string) string {
	if r.PodReloadURLFunc != nil {
		return r.PodReloadURLFunc(cluster, pod, endpointPath)
	}
	component := pod.Metadata.Labels["app.kubernetes.io/component"]
	port := api.StorageHTTPPort
	switch component {
	case "insert":
		port = api.InsertHTTPPort
	case "select":
		port = api.SelectHTTPPort
	case "agent":
		port = api.AgentHTTPPort
	}
	host := ""
	if ip := strings.TrimSpace(pod.Status.PodIP); ip != "" && net.ParseIP(ip) != nil {
		host = ip
	}
	if host == "" {
		ns := cluster.Metadata.Namespace
		if ns == "" {
			ns = "default"
		}
		svcName := headlessServiceName(cluster.Metadata.Name)
		if component == "agent" {
			svcName = agentServiceName(cluster.Metadata.Name)
		}
		host = fmt.Sprintf("%s.%s.%s.svc.cluster.local", pod.Metadata.Name, svcName, ns)
	}
	return fmt.Sprintf("http://%s%s", net.JoinHostPort(host, strconv.Itoa(int(port))), endpointPath)
}

// ReconcileAll lists and reconciles all ZeroMetricsCluster objects in namespace (or all namespaces if empty).
func (r *Reconciler) ReconcileAll(ctx context.Context, namespace string) error {
	list, err := r.K8s.ListZeroMetricsClusters(ctx, namespace)
	if err != nil {
		return err
	}
	var firstErr error
	for i := range list.Items {
		item := list.Items[i]
		if _, err := r.Reconcile(ctx, item.Metadata.Namespace, item.Metadata.Name); err != nil {
			r.Logger.Error("reconcile failed", "namespace", item.Metadata.Namespace, "name", item.Metadata.Name, "error", err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// Reconcile performs one idempotent reconciliation pass for the named ZeroMetricsCluster.
func (r *Reconciler) Reconcile(ctx context.Context, namespace, name string) (Result, error) {
	unlock, err := r.lockCluster(ctx, namespace+"/"+name)
	if err != nil {
		return Result{}, err
	}
	defer unlock()

	r.Metrics.IncReconciles()

	cluster, err := r.K8s.GetZeroMetricsCluster(ctx, namespace, name)
	if err != nil {
		if k8s.IsNotFound(err) {
			return Result{}, nil
		}
		r.Metrics.IncReconcileErrors()
		return Result{}, err
	}

	cluster.Spec.Default()
	if err := cluster.Validate(); err != nil {
		r.Metrics.IncReconcileErrors()
		r.markDegraded(ctx, cluster, "ValidationFailed", err.Error())
		return Result{}, err
	}

	agentEnabled := cluster.Spec.Agent.IsEnabled()

	// 1. Reconcile Services (Headless Storage + Insert + Select + optional Agent Headless).
	desiredServices := []*api.Service{
		BuildHeadlessService(cluster),
		BuildInsertService(cluster),
		BuildSelectService(cluster),
	}
	if agentEnabled {
		desiredServices = append(desiredServices, BuildAgentHeadlessService(cluster))
	}
	for _, desiredSvc := range desiredServices {
		if err := r.reconcileService(ctx, desiredSvc); err != nil {
			r.Metrics.IncReconcileErrors()
			r.markDegraded(ctx, cluster, "ServiceReconcileFailed", err.Error())
			return Result{}, err
		}
	}

	// 2. Render deterministic YAML ConfigMap(s) with SHA-256 configHash.
	yamlContent, configHash := RenderConfigYAML(cluster)
	configChanged, err := r.reconcileConfigMap(ctx, BuildConfigMap(cluster, yamlContent, configHash))
	if err != nil {
		r.Metrics.IncReconcileErrors()
		r.markDegraded(ctx, cluster, "ConfigMapReconcileFailed", err.Error())
		return Result{}, err
	}

	var (
		agentConfigHash    string
		agentConfigChanged bool
		agentSTS           *api.StatefulSet
	)
	if agentEnabled {
		agentYAML, hash := RenderAgentConfigYAML(cluster)
		agentConfigHash = hash
		agentConfigChanged, err = r.reconcileConfigMap(ctx, BuildAgentConfigMap(cluster, agentYAML, agentConfigHash))
		if err != nil {
			r.Metrics.IncReconcileErrors()
			r.markDegraded(ctx, cluster, "AgentConfigMapReconcileFailed", err.Error())
			return Result{}, err
		}
	}

	// 3. Reconcile Insert and Select Deployments (and optional Agent StatefulSet).
	insertDep, err := r.reconcileDeployment(ctx, BuildInsertDeployment(cluster, configHash))
	if err != nil {
		r.Metrics.IncReconcileErrors()
		r.markDegraded(ctx, cluster, "InsertReconcileFailed", err.Error())
		return Result{}, err
	}
	selectDep, err := r.reconcileDeployment(ctx, BuildSelectDeployment(cluster, configHash))
	if err != nil {
		r.Metrics.IncReconcileErrors()
		r.markDegraded(ctx, cluster, "SelectReconcileFailed", err.Error())
		return Result{}, err
	}
	if agentEnabled {
		agentSTS, err = r.reconcileStatefulSet(ctx, BuildAgentStatefulSet(cluster, agentConfigHash))
		if err != nil {
			r.Metrics.IncReconcileErrors()
			r.markDegraded(ctx, cluster, "AgentReconcileFailed", err.Error())
			return Result{}, err
		}
	}

	// 4. Reconcile Storage StatefulSet with safe online scale-out / scale-in reshard gating.
	storageSTS, scaleResult, scalePhase, err := r.reconcileStorageWithReshardGating(ctx, cluster, configHash, insertDep, selectDep)
	if err != nil {
		r.Metrics.IncReconcileErrors()
		return Result{}, err
	}
	if scalePhase != "" {
		return scaleResult, nil
	}

	// 5. Live Hot-Reload on config hash change when enabled (no destructive pod restart!).
	needClusterHotReload := cluster.Spec.HotReload.IsEnabled() && (configChanged || (cluster.Status.ConfigHash != "" && cluster.Status.ConfigHash != configHash))
	needAgentHotReload := agentEnabled && cluster.Spec.HotReload.IsEnabled() && (agentConfigChanged || (cluster.Status.AgentConfigHash != "" && cluster.Status.AgentConfigHash != agentConfigHash))
	if needClusterHotReload || needAgentHotReload {
		reloadedCount, err := r.triggerHotReloadTargets(ctx, cluster, needClusterHotReload, needAgentHotReload)
		if err != nil {
			r.Metrics.IncReconcileErrors()
			cluster.Status.SetCondition(api.Condition{
				Type:               "HotReloaded",
				Status:             "False",
				Reason:             "HotReloadFailed",
				Message:            err.Error(),
				ObservedGeneration: cluster.Metadata.Generation,
			}, r.now())
			r.markDegraded(ctx, cluster, "HotReloadFailed", err.Error())
			return Result{}, err
		}
		if reloadedCount > 0 {
			r.Metrics.IncHotReloads()
			hashLabel := shortHash(configHash)
			if needAgentHotReload && !needClusterHotReload {
				hashLabel = shortHash(agentConfigHash)
			}
			cluster.Status.SetCondition(api.Condition{
				Type:               "HotReloaded",
				Status:             "True",
				Reason:             "PodsReloaded",
				Message:            fmt.Sprintf("Live reloaded config %s across %d pods via %s", hashLabel, reloadedCount, cluster.Spec.HotReload.EndpointPath),
				ObservedGeneration: cluster.Metadata.Generation,
			}, r.now())
			r.recordEvent(ctx, cluster, "Normal", "HotReloaded", fmt.Sprintf("Live reloaded %d pods to config hash %s", reloadedCount, hashLabel))
		}
	}

	// 6. Compute final steady-state CRD status.
	desiredStorage := cluster.Spec.Storage.ReplicasVal()
	desiredInsert := cluster.Spec.Insert.ReplicasVal(api.DefaultInsertReplicas)
	desiredSelect := cluster.Spec.Select.ReplicasVal(api.DefaultSelectReplicas)

	readyStorage := storageSTS.Status.ReadyReplicas
	readyInsert := insertDep.Status.ReadyReplicas
	readySelect := selectDep.Status.ReadyReplicas

	var desiredAgent, readyAgent int32
	if agentEnabled {
		desiredAgent = cluster.Spec.Agent.ReplicasVal()
		readyAgent = agentSTS.Status.ReadyReplicas
	}

	cluster.Status.ObservedGeneration = cluster.Metadata.Generation
	cluster.Status.ReadyStorageReplicas = readyStorage
	cluster.Status.ReadyInsertReplicas = readyInsert
	cluster.Status.ReadySelectReplicas = readySelect
	cluster.Status.ReadyAgentReplicas = readyAgent
	cluster.Status.ConfigHash = configHash
	cluster.Status.AgentConfigHash = agentConfigHash

	cluster.Status.SetCondition(api.Condition{
		Type:               "Valid",
		Status:             "True",
		Reason:             "SpecValid",
		Message:            "ZeroMetricsCluster specification is valid",
		ObservedGeneration: cluster.Metadata.Generation,
	}, r.now())

	agentReady := !agentEnabled || readyAgent >= desiredAgent
	allZero := readyStorage == 0 && readyInsert == 0 && readySelect == 0 && (!agentEnabled || readyAgent == 0)
	replicaSummary := fmt.Sprintf("storage=%d/%d, insert=%d/%d, select=%d/%d", readyStorage, desiredStorage, readyInsert, desiredInsert, readySelect, desiredSelect)
	if agentEnabled {
		replicaSummary += fmt.Sprintf(", agent=%d/%d", readyAgent, desiredAgent)
	}

	var res Result
	switch {
	case readyStorage >= desiredStorage && readyInsert >= desiredInsert && readySelect >= desiredSelect && agentReady:
		cluster.Status.Phase = api.PhaseReady
		cluster.Status.SetCondition(api.Condition{
			Type:               "Ready",
			Status:             "True",
			Reason:             "ClusterReady",
			Message:            fmt.Sprintf("All replicas ready (%s)", replicaSummary),
			ObservedGeneration: cluster.Metadata.Generation,
		}, r.now())
	case allZero:
		cluster.Status.Phase = api.PhasePending
		cluster.Status.SetCondition(api.Condition{
			Type:               "Ready",
			Status:             "False",
			Reason:             "Provisioning",
			Message:            "Waiting for initial cluster pods to start",
			ObservedGeneration: cluster.Metadata.Generation,
		}, r.now())
		res.RequeueAfter = r.pollInterval()
	default:
		cluster.Status.Phase = api.PhaseReconciling
		cluster.Status.SetCondition(api.Condition{
			Type:               "Ready",
			Status:             "False",
			Reason:             "WaitingForReplicas",
			Message:            fmt.Sprintf("Waiting for replicas (%s)", replicaSummary),
			ObservedGeneration: cluster.Metadata.Generation,
		}, r.now())
		res.RequeueAfter = r.pollInterval()
	}

	if _, err := r.K8s.UpdateZeroMetricsClusterStatus(ctx, cluster); err != nil {
		r.Metrics.IncReconcileErrors()
		return Result{}, err
	}
	return res, nil
}

func (r *Reconciler) reconcileService(ctx context.Context, desired *api.Service) error {
	existing, err := r.K8s.GetService(ctx, desired.Metadata.Namespace, desired.Metadata.Name)
	if err != nil {
		if k8s.IsNotFound(err) {
			_, err = r.K8s.CreateService(ctx, desired)
			return err
		}
		return err
	}
	// Preserve immutable ClusterIP assigned by Kubernetes.
	if desired.Spec.ClusterIP == "" && existing.Spec.ClusterIP != "" {
		desired.Spec.ClusterIP = existing.Spec.ClusterIP
	}
	if jsonEqual(existing.Spec, desired.Spec) && jsonEqual(existing.Metadata.Labels, desired.Metadata.Labels) {
		return nil
	}
	desired.Metadata.ResourceVersion = existing.Metadata.ResourceVersion
	_, err = r.K8s.UpdateService(ctx, desired)
	return err
}

func (r *Reconciler) reconcileConfigMap(ctx context.Context, desired *api.ConfigMap) (bool, error) {
	existing, err := r.K8s.GetConfigMap(ctx, desired.Metadata.Namespace, desired.Metadata.Name)
	if err != nil {
		if k8s.IsNotFound(err) {
			_, err = r.K8s.CreateConfigMap(ctx, desired)
			return false, err
		}
		return false, err
	}
	prevHash := existing.Metadata.Annotations[api.AnnotationConfigHash]
	newHash := desired.Metadata.Annotations[api.AnnotationConfigHash]
	if prevHash == newHash && jsonEqual(existing.Data, desired.Data) {
		return false, nil
	}
	desired.Metadata.ResourceVersion = existing.Metadata.ResourceVersion
	if _, err := r.K8s.UpdateConfigMap(ctx, desired); err != nil {
		return false, err
	}
	return true, nil
}

func (r *Reconciler) reconcileDeployment(ctx context.Context, desired *api.Deployment) (*api.Deployment, error) {
	existing, err := r.K8s.GetDeployment(ctx, desired.Metadata.Namespace, desired.Metadata.Name)
	if err != nil {
		if k8s.IsNotFound(err) {
			return r.K8s.CreateDeployment(ctx, desired)
		}
		return nil, err
	}
	if jsonEqual(existing.Spec, desired.Spec) && jsonEqual(existing.Metadata.Labels, desired.Metadata.Labels) {
		return existing, nil
	}
	desired.Metadata.ResourceVersion = existing.Metadata.ResourceVersion
	return r.K8s.UpdateDeployment(ctx, desired)
}

func (r *Reconciler) reconcileStatefulSet(ctx context.Context, desired *api.StatefulSet) (*api.StatefulSet, error) {
	existing, err := r.K8s.GetStatefulSet(ctx, desired.Metadata.Namespace, desired.Metadata.Name)
	if err != nil {
		if k8s.IsNotFound(err) {
			return r.K8s.CreateStatefulSet(ctx, desired)
		}
		return nil, err
	}
	if jsonEqual(existing.Spec, desired.Spec) && jsonEqual(existing.Metadata.Labels, desired.Metadata.Labels) {
		return existing, nil
	}
	desired.Metadata.ResourceVersion = existing.Metadata.ResourceVersion
	return r.K8s.UpdateStatefulSet(ctx, desired)
}

func (r *Reconciler) reconcileStorageWithReshardGating(
	ctx context.Context,
	cluster *api.ZeroMetricsCluster,
	configHash string,
	insertDep *api.Deployment,
	selectDep *api.Deployment,
) (*api.StatefulSet, Result, api.ClusterPhase, error) {
	desiredStorage := cluster.Spec.Storage.ReplicasVal()
	existingSTS, err := r.K8s.GetStatefulSet(ctx, cluster.Metadata.Namespace, storageSTSName(cluster.Metadata.Name))
	if err != nil {
		if k8s.IsNotFound(err) {
			created, createErr := r.K8s.CreateStatefulSet(ctx, BuildStorageStatefulSet(cluster, desiredStorage, configHash))
			if createErr != nil {
				r.markDegraded(ctx, cluster, "StorageCreateFailed", createErr.Error())
				return nil, Result{}, "", createErr
			}
			return created, Result{}, "", nil
		}
		r.markDegraded(ctx, cluster, "StorageGetFailed", err.Error())
		return nil, Result{}, "", err
	}

	currentStorage := existingSTS.Spec.ReplicasVal()

	// Case A: Scale-Out initiated (desired > current).
	if desiredStorage > currentStorage {
		return r.handleScaleOut(ctx, cluster, existingSTS, currentStorage, desiredStorage, configHash, insertDep, selectDep, false)
	}

	// Case B: Continuing an in-flight Scale-Out after StatefulSet was already expanded.
	if rs := cluster.Status.ReshardStatus; rs != nil &&
		rs.Direction == "scale_out" &&
		rs.TargetReplicas == desiredStorage &&
		desiredStorage == currentStorage &&
		rs.Phase != "" && rs.Phase != "completed" && rs.Phase != "failed" {
		fromReplicas := rs.FromReplicas
		if fromReplicas <= 0 || fromReplicas >= desiredStorage {
			fromReplicas = desiredStorage - 1
		}
		alreadyTriggered := rs.Phase != "waiting_pods"
		return r.handleScaleOut(ctx, cluster, existingSTS, fromReplicas, desiredStorage, configHash, insertDep, selectDep, alreadyTriggered)
	}

	// Case C: Scale-In (desired < current) — NEVER shrink StatefulSet before evacuation completes!
	if desiredStorage < currentStorage {
		return r.handleScaleIn(ctx, cluster, existingSTS, currentStorage, desiredStorage, configHash, insertDep, selectDep)
	}

	// Case D: Steady state — only update StatefulSet if spec actually changed (preserves zero-restart hot-reload).
	desiredSTS := BuildStorageStatefulSet(cluster, desiredStorage, configHash)
	if !jsonEqual(existingSTS.Spec, desiredSTS.Spec) || !jsonEqual(existingSTS.Metadata.Labels, desiredSTS.Metadata.Labels) {
		desiredSTS.Metadata.ResourceVersion = existingSTS.Metadata.ResourceVersion
		updated, updateErr := r.K8s.UpdateStatefulSet(ctx, desiredSTS)
		if updateErr != nil {
			r.markDegraded(ctx, cluster, "StorageUpdateFailed", updateErr.Error())
			return nil, Result{}, "", updateErr
		}
		return updated, Result{}, "", nil
	}
	return existingSTS, Result{}, "", nil
}

func jsonEqual(a, b any) bool {
	ab, errA := json.Marshal(a)
	bb, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(ab, bb)
}

func (r *Reconciler) handleScaleOut(
	ctx context.Context,
	cluster *api.ZeroMetricsCluster,
	existingSTS *api.StatefulSet,
	fromReplicas, desiredStorage int32,
	configHash string,
	insertDep, selectDep *api.Deployment,
	alreadyTriggered bool,
) (*api.StatefulSet, Result, api.ClusterPhase, error) {
	sts := existingSTS
	if existingSTS.Spec.ReplicasVal() < desiredStorage {
		desiredSTS := BuildStorageStatefulSet(cluster, desiredStorage, configHash)
		desiredSTS.Metadata.ResourceVersion = existingSTS.Metadata.ResourceVersion
		updated, err := r.K8s.UpdateStatefulSet(ctx, desiredSTS)
		if err != nil {
			r.markDegraded(ctx, cluster, "ScaleOutStatefulSetFailed", err.Error())
			return nil, Result{}, "", err
		}
		sts = updated
	}

	// Wait until all desired storage pods are Ready before calling ZeroMetrics scale add API.
	ready, err := r.storagePodsReady(ctx, cluster, sts, desiredStorage)
	if err != nil {
		r.markDegraded(ctx, cluster, "PodListFailed", err.Error())
		return nil, Result{}, "", err
	}
	if !ready {
		cluster.Status.Phase = api.PhaseScaling
		cluster.Status.ObservedGeneration = cluster.Metadata.Generation
		cluster.Status.ReadyStorageReplicas = sts.Status.ReadyReplicas
		cluster.Status.ReadyInsertReplicas = insertDep.Status.ReadyReplicas
		cluster.Status.ReadySelectReplicas = selectDep.Status.ReadyReplicas
		cluster.Status.ReshardStatus = &api.ReshardStatus{
			Phase:              "waiting_pods",
			Direction:          "scale_out",
			FromReplicas:       fromReplicas,
			TargetReplicas:     desiredStorage,
			Message:            fmt.Sprintf("Scaled StatefulSet %d->%d; waiting for new storage pods to become Ready", fromReplicas, desiredStorage),
			LastTransitionTime: r.now().UTC().Format(time.RFC3339),
		}
		cluster.Status.SetCondition(api.Condition{
			Type:               "Ready",
			Status:             "False",
			Reason:             "ScalingStorageOut",
			Message:            cluster.Status.ReshardStatus.Message,
			ObservedGeneration: cluster.Metadata.Generation,
		}, r.now())
		if _, err := r.K8s.UpdateZeroMetricsClusterStatus(ctx, cluster); err != nil {
			return nil, Result{}, "", err
		}
		return sts, Result{RequeueAfter: r.pollInterval()}, api.PhaseScaling, nil
	}

	if !cluster.Spec.Autoscale.IsAutoReshard() {
		r.Metrics.IncScaleOut()
		cluster.Status.ReshardStatus = &api.ReshardStatus{
			Phase:              "completed",
			Direction:          "scale_out",
			FromReplicas:       fromReplicas,
			TargetReplicas:     desiredStorage,
			Message:            fmt.Sprintf("Scaled storage %d->%d without auto-reshard", fromReplicas, desiredStorage),
			LastTransitionTime: r.now().UTC().Format(time.RFC3339),
		}
		return sts, Result{}, "", nil
	}

	if !alreadyTriggered {
		clusterKey := cluster.Metadata.Namespace + "/" + cluster.Metadata.Name
		if cluster.Status.ReshardStatus != nil && cluster.Status.ReshardStatus.Phase == "completed" && cluster.Status.ReshardStatus.OperationID != "" {
			r.setPrevCompletedOpID(clusterKey, cluster.Status.ReshardStatus.OperationID)
		}
		addedNodes := make([]ScaleNode, 0, desiredStorage-fromReplicas)
		for ord := fromReplicas; ord < desiredStorage; ord++ {
			addedNodes = append(addedNodes, StorageNodeForOrdinal(cluster, ord))
		}
		scaleResp, err := r.callScaleAPI(ctx, cluster, ScaleRequest{
			Action: "add",
			Nodes:  addedNodes,
		})
		if err != nil {
			r.markDegraded(ctx, cluster, "ScaleOutAPIFailed", err.Error())
			return nil, Result{}, "", err
		}
		cluster.Status.ReshardStatus = &api.ReshardStatus{
			Phase:              "migrating",
			OperationID:        scaleResp.OperationID,
			Direction:          "scale_out",
			FromReplicas:       fromReplicas,
			TargetReplicas:     desiredStorage,
			Message:            fmt.Sprintf("Initiated online scale-out reshard %d->%d", fromReplicas, desiredStorage),
			LastTransitionTime: r.now().UTC().Format(time.RFC3339),
		}
		r.recordEvent(ctx, cluster, "Normal", "ScaleOutStarted", cluster.Status.ReshardStatus.Message)
	}

	done, info, err := r.pollReshardUntilDoneOrPause(ctx, cluster)
	if err != nil {
		var termErr *reshardTerminalError
		if errors.As(err, &termErr) {
			cluster.Status.ReshardStatus.Phase = "failed"
		}
		cluster.Status.ReshardStatus.Message = err.Error()
		r.markDegraded(ctx, cluster, "ScaleOutReshardFailed", err.Error())
		return nil, Result{}, "", err
	}
	r.mergeReshardInfo(cluster.Status.ReshardStatus, info)
	if !done {
		cluster.Status.Phase = api.PhaseResharding
		cluster.Status.ObservedGeneration = cluster.Metadata.Generation
		cluster.Status.ReadyStorageReplicas = sts.Status.ReadyReplicas
		cluster.Status.ReadyInsertReplicas = insertDep.Status.ReadyReplicas
		cluster.Status.ReadySelectReplicas = selectDep.Status.ReadyReplicas
		cluster.Status.SetCondition(api.Condition{
			Type:               "Ready",
			Status:             "False",
			Reason:             "ReshardingInProgress",
			Message:            fmt.Sprintf("Scale-out reshard phase=%s (%d/%d slot moves)", cluster.Status.ReshardStatus.Phase, cluster.Status.ReshardStatus.CompletedSlotMoves, cluster.Status.ReshardStatus.TotalSlotMoves),
			ObservedGeneration: cluster.Metadata.Generation,
		}, r.now())
		if _, err := r.K8s.UpdateZeroMetricsClusterStatus(ctx, cluster); err != nil {
			return nil, Result{}, "", err
		}
		return sts, Result{RequeueAfter: r.pollInterval()}, api.PhaseResharding, nil
	}

	cluster.Status.ReshardStatus.Phase = "completed"
	cluster.Status.ReshardStatus.Message = fmt.Sprintf("Online scale-out reshard %d->%d completed", fromReplicas, desiredStorage)
	cluster.Status.ReshardStatus.LastTransitionTime = r.now().UTC().Format(time.RFC3339)
	r.Metrics.IncScaleOut()
	r.recordEvent(ctx, cluster, "Normal", "ScaleOutCompleted", cluster.Status.ReshardStatus.Message)
	return sts, Result{}, "", nil
}

func (r *Reconciler) handleScaleIn(
	ctx context.Context,
	cluster *api.ZeroMetricsCluster,
	existingSTS *api.StatefulSet,
	currentStorage, desiredStorage int32,
	configHash string,
	insertDep, selectDep *api.Deployment,
) (*api.StatefulSet, Result, api.ClusterPhase, error) {
	if !cluster.Spec.Autoscale.IsDrainBeforeShrink() {
		desiredSTS := BuildStorageStatefulSet(cluster, desiredStorage, configHash)
		desiredSTS.Metadata.ResourceVersion = existingSTS.Metadata.ResourceVersion
		updated, err := r.K8s.UpdateStatefulSet(ctx, desiredSTS)
		if err != nil {
			r.markDegraded(ctx, cluster, "ScaleInStatefulSetFailed", err.Error())
			return nil, Result{}, "", err
		}
		r.Metrics.IncScaleIn()
		return updated, Result{}, "", nil
	}

	// Check if a drain/reshard for this exact scale-in target is already in progress.
	inFlight := cluster.Status.ReshardStatus != nil &&
		cluster.Status.ReshardStatus.Direction == "scale_in" &&
		cluster.Status.ReshardStatus.TargetReplicas == desiredStorage &&
		cluster.Status.ReshardStatus.Phase != "" &&
		cluster.Status.ReshardStatus.Phase != "completed" &&
		cluster.Status.ReshardStatus.Phase != "failed"

	if !inFlight {
		clusterKey := cluster.Metadata.Namespace + "/" + cluster.Metadata.Name
		if cluster.Status.ReshardStatus != nil && cluster.Status.ReshardStatus.Phase == "completed" && cluster.Status.ReshardStatus.OperationID != "" {
			r.setPrevCompletedOpID(clusterKey, cluster.Status.ReshardStatus.OperationID)
		}
		departingNodes := make([]ScaleNode, 0, currentStorage-desiredStorage)
		for ord := desiredStorage; ord < currentStorage; ord++ {
			departingNodes = append(departingNodes, StorageNodeForOrdinal(cluster, ord))
		}
		scaleResp, err := r.callScaleAPI(ctx, cluster, ScaleRequest{
			Action: "remove",
			Nodes:  departingNodes,
		})
		if err != nil {
			// NEVER shrink StatefulSet when evacuation request fails!
			r.markDegraded(ctx, cluster, "ScaleInAPIFailed", err.Error())
			return nil, Result{}, "", err
		}
		cluster.Status.ReshardStatus = &api.ReshardStatus{
			Phase:              "migrating",
			OperationID:        scaleResp.OperationID,
			Direction:          "scale_in",
			FromReplicas:       currentStorage,
			TargetReplicas:     desiredStorage,
			Message:            fmt.Sprintf("Evacuating departing storage pods %d..%d before StatefulSet shrink", desiredStorage, currentStorage-1),
			LastTransitionTime: r.now().UTC().Format(time.RFC3339),
		}
		r.recordEvent(ctx, cluster, "Normal", "ScaleInDrainStarted", cluster.Status.ReshardStatus.Message)
	}

	// Poll ZeroMetrics cluster reshard status — StatefulSet MUST NOT shrink while still migrating!
	done, info, err := r.pollReshardUntilDoneOrPause(ctx, cluster)
	if err != nil {
		// NEVER shrink StatefulSet on transient HTTP/JSON errors OR terminal reshard failure.
		// Preserve in-flight phase on transient errors so the next reconcile resumes polling
		// instead of issuing a duplicate scale-remove request.
		var termErr *reshardTerminalError
		if errors.As(err, &termErr) {
			cluster.Status.ReshardStatus.Phase = "failed"
		}
		cluster.Status.ReshardStatus.Message = err.Error()
		r.markDegraded(ctx, cluster, "ScaleInReshardFailed", err.Error())
		return nil, Result{}, "", err
	}
	r.mergeReshardInfo(cluster.Status.ReshardStatus, info)
	if !done {
		cluster.Status.Phase = api.PhaseResharding
		cluster.Status.ObservedGeneration = cluster.Metadata.Generation
		cluster.Status.ReadyStorageReplicas = existingSTS.Status.ReadyReplicas
		cluster.Status.ReadyInsertReplicas = insertDep.Status.ReadyReplicas
		cluster.Status.ReadySelectReplicas = selectDep.Status.ReadyReplicas
		cluster.Status.SetCondition(api.Condition{
			Type:               "Ready",
			Status:             "False",
			Reason:             "DrainingBeforeShrink",
			Message:            fmt.Sprintf("Holding StatefulSet at %d replicas until drain completes (phase=%s, %d/%d moves)", currentStorage, cluster.Status.ReshardStatus.Phase, cluster.Status.ReshardStatus.CompletedSlotMoves, cluster.Status.ReshardStatus.TotalSlotMoves),
			ObservedGeneration: cluster.Metadata.Generation,
		}, r.now())
		if _, err := r.K8s.UpdateZeroMetricsClusterStatus(ctx, cluster); err != nil {
			return nil, Result{}, "", err
		}
		return existingSTS, Result{RequeueAfter: r.pollInterval()}, api.PhaseResharding, nil
	}

	// Reshard/drain is confirmed completed — ONLY NOW shrink the Storage StatefulSet!
	desiredSTS := BuildStorageStatefulSet(cluster, desiredStorage, configHash)
	desiredSTS.Metadata.ResourceVersion = existingSTS.Metadata.ResourceVersion
	shrunk, err := r.K8s.UpdateStatefulSet(ctx, desiredSTS)
	if err != nil {
		r.markDegraded(ctx, cluster, "ScaleInShrinkFailed", err.Error())
		return nil, Result{}, "", err
	}
	cluster.Status.ReshardStatus.Phase = "completed"
	cluster.Status.ReshardStatus.Message = fmt.Sprintf("Evacuation completed and storage StatefulSet shrunk %d->%d", currentStorage, desiredStorage)
	cluster.Status.ReshardStatus.LastTransitionTime = r.now().UTC().Format(time.RFC3339)
	r.Metrics.IncScaleIn()
	r.recordEvent(ctx, cluster, "Normal", "ScaleInCompleted", cluster.Status.ReshardStatus.Message)
	return shrunk, Result{}, "", nil
}

func (r *Reconciler) storagePodsReady(ctx context.Context, cluster *api.ZeroMetricsCluster, sts *api.StatefulSet, desired int32) (bool, error) {
	selector := fmt.Sprintf("app.kubernetes.io/instance=%s,app.kubernetes.io/component=storage", cluster.Metadata.Name)
	pods, err := r.K8s.ListPods(ctx, cluster.Metadata.Namespace, selector)
	if err != nil {
		return false, err
	}
	if len(pods.Items) == 0 {
		return sts.Status.ReadyReplicas >= desired, nil
	}
	readyByName := make(map[string]bool, len(pods.Items))
	for _, p := range pods.Items {
		if p.IsReady() {
			readyByName[p.Metadata.Name] = true
		}
	}
	for ord := int32(0); ord < desired; ord++ {
		if !readyByName[StoragePodName(cluster.Metadata.Name, ord)] {
			return false, nil
		}
	}
	return true, nil
}

func (r *Reconciler) pollReshardUntilDoneOrPause(ctx context.Context, cluster *api.ZeroMetricsCluster) (bool, *ClusterReshardInfo, error) {
	timeout := time.Duration(cluster.Spec.Autoscale.RebalanceTimeoutSeconds) * time.Second
	var startedAt time.Time
	if cluster.Status.ReshardStatus != nil && cluster.Status.ReshardStatus.LastTransitionTime != "" {
		if parsed, err := time.Parse(time.RFC3339, cluster.Status.ReshardStatus.LastTransitionTime); err == nil {
			startedAt = parsed
		}
	}

	attempts := r.maxPolls()
	clusterKey := cluster.Metadata.Namespace + "/" + cluster.Metadata.Name
	prevDoneOpID := r.getPrevCompletedOpID(clusterKey)
	expectedOpID := ""
	if cluster.Status.ReshardStatus != nil {
		expectedOpID = cluster.Status.ReshardStatus.OperationID
	}
	var lastInfo *ClusterReshardInfo
	for attempt := 0; attempt < attempts; attempt++ {
		if !startedAt.IsZero() && timeout > 0 && r.now().Sub(startedAt) > timeout {
			return false, lastInfo, &reshardTerminalError{
				msg: fmt.Sprintf("reshard operation exceeded rebalanceTimeoutSeconds (%ds)", cluster.Spec.Autoscale.RebalanceTimeoutSeconds),
			}
		}
		info, err := r.getClusterReshardStatus(ctx, cluster)
		if err != nil {
			return false, lastInfo, err
		}
		lastInfo = info
		phase := strings.ToLower(strings.TrimSpace(info.Phase))
		switch phase {
		case "completed":
			// Guard against stale "completed" status left over from a prior completed operation.
			if prevDoneOpID != "" && info.OperationID == prevDoneOpID && expectedOpID != "" && expectedOpID != prevDoneOpID {
				info.Phase = "migrating"
			} else {
				return true, info, nil
			}
		case "failed":
			msg := info.LastError
			if msg == "" {
				msg = "cluster reported reshard phase=failed"
			}
			return false, info, &reshardTerminalError{
				msg: fmt.Sprintf("reshard failed: %s", msg),
			}
		}
		if attempt+1 < attempts {
			select {
			case <-ctx.Done():
				return false, lastInfo, ctx.Err()
			case <-time.After(r.pollInterval()):
			}
		}
	}
	return false, lastInfo, nil
}

func (r *Reconciler) mergeReshardInfo(dst *api.ReshardStatus, src *ClusterReshardInfo) {
	if dst == nil || src == nil {
		return
	}
	if src.Phase != "" {
		dst.Phase = strings.ToLower(strings.TrimSpace(src.Phase))
	}
	if src.OperationID != "" {
		dst.OperationID = src.OperationID
	}
	dst.TotalSlotMoves = src.TotalSlotMoves
	dst.CompletedSlotMoves = src.CompletedSlotMoves
	dst.BytesMigrated = src.BytesMigrated
}

func (r *Reconciler) callScaleAPI(ctx context.Context, cluster *api.ZeroMetricsCluster, payload ScaleRequest) (*ScaleResponse, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal scale request: %w", err)
	}
	endpoint := r.adminEndpoint(cluster) + "/api/v1/admin/cluster/scale"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("build scale request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := r.httpClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("POST %s: %w", endpoint, err)
	}
	defer resp.Body.Close()

	body, err := readLimitedPodBody(resp.Body, MaxPodResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("read scale response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("POST %s returned HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var parsed ScaleResponse
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("decode scale response JSON: %w", err)
		}
	}
	return &parsed, nil
}

func (r *Reconciler) getClusterReshardStatus(ctx context.Context, cluster *api.ZeroMetricsCluster) (*ClusterReshardInfo, error) {
	endpoint := r.adminEndpoint(cluster) + "/api/v1/status/cluster"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build cluster status request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := r.httpClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET %s: %w", endpoint, err)
	}
	defer resp.Body.Close()

	body, err := readLimitedPodBody(resp.Body, MaxPodResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("read cluster status response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("GET %s returned HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	// Accept both Prometheus envelope {"status":"success","data":{"reshard":{...}}} and direct {"reshard":{...}}.
	var envelope struct {
		Status  string              `json:"status"`
		Error   string              `json:"error"`
		Reshard *ClusterReshardInfo `json:"reshard"`
		Data    *struct {
			Reshard *ClusterReshardInfo `json:"reshard"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, fmt.Errorf("decode cluster status JSON: %w", err)
	}
	if strings.EqualFold(envelope.Status, "error") {
		return nil, fmt.Errorf("cluster status reported error: %s", envelope.Error)
	}
	if envelope.Data != nil && envelope.Data.Reshard != nil {
		return envelope.Data.Reshard, nil
	}
	if envelope.Reshard != nil {
		return envelope.Reshard, nil
	}
	return &ClusterReshardInfo{Phase: "idle"}, nil
}

func (r *Reconciler) triggerHotReload(ctx context.Context, cluster *api.ZeroMetricsCluster) (int, error) {
	return r.triggerHotReloadTargets(ctx, cluster, true, true)
}

func (r *Reconciler) triggerHotReloadTargets(ctx context.Context, cluster *api.ZeroMetricsCluster, reloadCluster, reloadAgent bool) (int, error) {
	selector := fmt.Sprintf("app.kubernetes.io/instance=%s", cluster.Metadata.Name)
	podList, err := r.K8s.ListPods(ctx, cluster.Metadata.Namespace, selector)
	if err != nil {
		return 0, fmt.Errorf("list pods for hot reload: %w", err)
	}
	pods := append([]api.Pod(nil), podList.Items...)
	sort.Slice(pods, func(i, j int) bool {
		return pods[i].Metadata.Name < pods[j].Metadata.Name
	})

	endpointPath := cluster.Spec.HotReload.EndpointPath
	reloaded := 0
	var errs []string
	for _, pod := range pods {
		if !pod.IsReady() {
			continue
		}
		isAgent := pod.Metadata.Labels["app.kubernetes.io/component"] == "agent"
		if isAgent && !reloadAgent {
			continue
		}
		if !isAgent && !reloadCluster {
			continue
		}
		reloadURL := r.podReloadURL(cluster, pod, endpointPath)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, reloadURL, nil)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", pod.Metadata.Name, err))
			continue
		}
		resp, err := r.httpClient().Do(req)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", pod.Metadata.Name, err))
			continue
		}
		body, readErr := readLimitedPodBody(resp.Body, MaxPodResponseBytes)
		resp.Body.Close()
		if readErr != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", pod.Metadata.Name, readErr))
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			errs = append(errs, fmt.Sprintf("%s: HTTP %d (%s)", pod.Metadata.Name, resp.StatusCode, strings.TrimSpace(string(body))))
			continue
		}
		reloaded++
	}
	if len(errs) > 0 {
		return reloaded, fmt.Errorf("hot reload failed on pods: %s", strings.Join(errs, "; "))
	}
	return reloaded, nil
}

func (r *Reconciler) markDegraded(ctx context.Context, cluster *api.ZeroMetricsCluster, reason, message string) {
	cluster.Status.Phase = api.PhaseDegraded
	cluster.Status.ObservedGeneration = cluster.Metadata.Generation
	if reason == "ValidationFailed" {
		cluster.Status.SetCondition(api.Condition{
			Type:               "Valid",
			Status:             "False",
			Reason:             reason,
			Message:            message,
			ObservedGeneration: cluster.Metadata.Generation,
		}, r.now())
	}
	cluster.Status.SetCondition(api.Condition{
		Type:               "Ready",
		Status:             "False",
		Reason:             reason,
		Message:            message,
		ObservedGeneration: cluster.Metadata.Generation,
	}, r.now())
	if _, err := r.K8s.UpdateZeroMetricsClusterStatus(ctx, cluster); err != nil {
		r.Logger.Error("failed to persist Degraded status", "namespace", cluster.Metadata.Namespace, "name", cluster.Metadata.Name, "error", err)
	}
	r.recordEvent(ctx, cluster, "Warning", reason, message)
}

func (r *Reconciler) recordEvent(ctx context.Context, cluster *api.ZeroMetricsCluster, evType, reason, message string) {
	if cluster.Metadata.Namespace == "" || cluster.Metadata.Name == "" {
		return
	}
	now := r.now().UTC()
	ts := now.Format(time.RFC3339)
	ev := &api.Event{
		TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "Event"},
		Metadata: api.ObjectMeta{
			Name:      fmt.Sprintf("%s.%x", cluster.Metadata.Name, now.UnixNano()),
			Namespace: cluster.Metadata.Namespace,
		},
		InvolvedObject: api.ObjectReference{
			APIVersion: api.APIVersion,
			Kind:       api.Kind,
			Namespace:  cluster.Metadata.Namespace,
			Name:       cluster.Metadata.Name,
			UID:        cluster.Metadata.UID,
		},
		Reason:         reason,
		Message:        message,
		Type:           evType,
		Source:         api.EventSource{Component: "zm-operator"},
		FirstTimestamp: ts,
		LastTimestamp:  ts,
		Count:          1,
	}
	if _, err := r.K8s.CreateEvent(ctx, ev); err != nil {
		r.Logger.Debug("best-effort event creation failed", "reason", reason, "error", err)
	}
}
