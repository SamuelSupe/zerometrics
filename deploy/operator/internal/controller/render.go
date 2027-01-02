package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/samuelsupe/zerometrics/deploy/operator/internal/api"
)

const (
	configMapFileKey      = "deployment.yaml"
	agentConfigMapFileKey = "zeroagent.yaml"
	objectCredMount       = "/etc/zerometrics/object-creds"
)

// ScaleNode describes a storage node sent to ZeroMetrics's online cluster scale API.
type ScaleNode struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	Zone    string `json:"zone"`
}

func headlessServiceName(name string) string { return name + "-storage-headless" }
func insertServiceName(name string) string   { return name + "-insert" }
func selectServiceName(name string) string   { return name + "-select" }
func agentServiceName(name string) string    { return name + "-agent" }
func configMapName(name string) string       { return name + "-config" }
func agentConfigMapName(name string) string  { return name + "-agent-config" }
func storageSTSName(name string) string      { return name + "-storage" }
func insertDeployName(name string) string    { return name + "-insert" }
func selectDeployName(name string) string    { return name + "-select" }
func agentSTSName(name string) string        { return name + "-agent" }

// StoragePodName returns the StatefulSet pod name for a given ordinal.
func StoragePodName(clusterName string, ordinal int32) string {
	return fmt.Sprintf("%s-storage-%d", clusterName, ordinal)
}

// AgentPodName returns the zeroagent StatefulSet pod name for a given ordinal.
func AgentPodName(clusterName string, ordinal int32) string {
	return fmt.Sprintf("%s-agent-%d", clusterName, ordinal)
}

// AgentRemoteWriteURL returns the auto-wired cluster-internal Remote Write endpoint for zeroagent.
func AgentRemoteWriteURL(cluster *api.ZeroMetricsCluster) string {
	return fmt.Sprintf("http://%s:%d/api/v1/write", insertServiceName(cluster.Metadata.Name), api.InsertHTTPPort)
}

// HeadlessDNSService returns the Kubernetes DNS SRV target for storage peer discovery.
func HeadlessDNSService(cluster *api.ZeroMetricsCluster) string {
	ns := cluster.Metadata.Namespace
	if ns == "" {
		ns = "default"
	}
	return fmt.Sprintf("%s.%s.svc.cluster.local:%d", headlessServiceName(cluster.Metadata.Name), ns, api.StorageRPCPort)
}

// StorageNodeForOrdinal constructs the stable node descriptor for storage ordinal i.
func StorageNodeForOrdinal(cluster *api.ZeroMetricsCluster, ordinal int32) ScaleNode {
	ns := cluster.Metadata.Namespace
	if ns == "" {
		ns = "default"
	}
	podName := StoragePodName(cluster.Metadata.Name, ordinal)
	zone := fmt.Sprintf("zone-%d", ordinal%3)
	if len(cluster.Spec.Storage.Zones) > 0 {
		zone = cluster.Spec.Storage.Zones[int(ordinal)%len(cluster.Spec.Storage.Zones)]
	}
	return ScaleNode{
		ID:      podName,
		Address: fmt.Sprintf("%s.%s.%s.svc.cluster.local:%d", podName, headlessServiceName(cluster.Metadata.Name), ns, api.StorageRPCPort),
		Zone:    zone,
	}
}

func commonLabels(cluster *api.ZeroMetricsCluster, component string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "zerometrics",
		"app.kubernetes.io/instance":   cluster.Metadata.Name,
		"app.kubernetes.io/component":  component,
		"app.kubernetes.io/managed-by": "zm-operator",
		"app.kubernetes.io/part-of":    "zerometrics",
	}
}

func selectorLabels(cluster *api.ZeroMetricsCluster, component string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":      "zerometrics",
		"app.kubernetes.io/instance":  cluster.Metadata.Name,
		"app.kubernetes.io/component": component,
	}
}

func ownerReferences(cluster *api.ZeroMetricsCluster) []api.OwnerReference {
	if cluster.Metadata.UID == "" {
		return nil
	}
	return []api.OwnerReference{
		{
			APIVersion:         api.APIVersion,
			Kind:               api.Kind,
			Name:               cluster.Metadata.Name,
			UID:                cluster.Metadata.UID,
			Controller:         api.BoolPtr(true),
			BlockOwnerDeletion: api.BoolPtr(true),
		},
	}
}

func podSecurityContext() *api.PodSecurityContext {
	return &api.PodSecurityContext{
		RunAsNonRoot: api.BoolPtr(true),
		RunAsUser:    api.Int64Ptr(10001),
		RunAsGroup:   api.Int64Ptr(10001),
		FSGroup:      api.Int64Ptr(10001),
		SeccompProfile: &api.SeccompProfile{
			Type: "RuntimeDefault",
		},
	}
}

func containerSecurityContext() *api.SecurityContext {
	return &api.SecurityContext{
		AllowPrivilegeEscalation: api.BoolPtr(false),
		ReadOnlyRootFilesystem:   api.BoolPtr(true),
		Capabilities:             &api.Capabilities{Drop: []string{"ALL"}},
	}
}

func serviceAccountName(spec api.ZeroMetricsClusterSpec) string {
	if spec.ObjectStorage != nil {
		return strings.TrimSpace(spec.ObjectStorage.ServiceAccountName)
	}
	return ""
}

// yamlQuote encodes s as a strict JSON-subset double-quoted YAML scalar.
// Every control character, CR, LF, NUL, quote, backslash, and Unicode line separator
// is escaped using standard JSON/YAML \uXXXX or short escapes so YAML injection is impossible.
func yamlQuote(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) || r == '\u2028' || r == '\u2029' {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// yamlSafeEnum emits val unquoted ONLY when it strictly matches one of the
// compile-time allowlisted lowercase ASCII enum tokens; any other value is
// safely quoted with yamlQuote so even unvalidated structs cannot inject YAML.
func yamlSafeEnum(val string, allowed ...string) string {
	for _, ok := range allowed {
		if val == ok {
			return val
		}
	}
	return yamlQuote(val)
}

// RenderConfigYAML deterministically renders the ZeroMetrics cluster YAML configuration and its SHA-256 hex digest.
func RenderConfigYAML(cluster *api.ZeroMetricsCluster) (string, string) {
	spec := cluster.Spec
	spec.Default()

	var b strings.Builder
	b.WriteString("api_version: zerometrics/v6\n")
	b.WriteString("cluster:\n")
	fmt.Fprintf(&b, "  id: %s\n", yamlQuote(cluster.Metadata.Name))
	fmt.Fprintf(&b, "  replication_factor: %d\n", *spec.ReplicationFactor)
	fmt.Fprintf(&b, "  write_mode: %s\n", yamlSafeEnum(spec.WriteMode, "quorum", "all", "async", "fast"))
	b.WriteString("  storage_nodes:\n")
	replicas := spec.Storage.ReplicasVal()
	for i := int32(0); i < replicas; i++ {
		node := StorageNodeForOrdinal(cluster, i)
		fmt.Fprintf(&b, "    - id: %s\n", yamlQuote(node.ID))
		fmt.Fprintf(&b, "      zone: %s\n", yamlQuote(node.Zone))
		fmt.Fprintf(&b, "      address: %s\n", yamlQuote(node.Address))
		b.WriteString("      data_dir: /var/lib/zerometrics\n")
	}

	b.WriteString("discovery:\n")
	fmt.Fprintf(&b, "  mode: %s\n", yamlSafeEnum(spec.Discovery.Mode, "dns_srv", "seeds"))
	if spec.Discovery.Mode == "dns_srv" {
		fmt.Fprintf(&b, "  dns_service: %s\n", yamlQuote(HeadlessDNSService(cluster)))
	}
	if len(spec.Discovery.Seeds) > 0 {
		seeds := append([]string(nil), spec.Discovery.Seeds...)
		sort.Strings(seeds)
		b.WriteString("  seeds:\n")
		for _, seed := range seeds {
			fmt.Fprintf(&b, "    - %s\n", yamlQuote(seed))
		}
	}
	fmt.Fprintf(&b, "  poll_interval_ms: %d\n", spec.Discovery.PollIntervalMs)
	fmt.Fprintf(&b, "  lease_ttl_ms: %d\n", spec.Discovery.LeaseTtlMs)

	b.WriteString("autoscale:\n")
	fmt.Fprintf(&b, "  enabled: %t\n", spec.Autoscale.IsEnabled())
	fmt.Fprintf(&b, "  auto_reshard: %t\n", spec.Autoscale.IsAutoReshard())
	fmt.Fprintf(&b, "  drain_before_shrink: %t\n", spec.Autoscale.IsDrainBeforeShrink())
	fmt.Fprintf(&b, "  rebalance_timeout_seconds: %d\n", spec.Autoscale.RebalanceTimeoutSeconds)

	b.WriteString("exemplars:\n")
	fmt.Fprintf(&b, "  mode: %s\n", yamlSafeEnum(spec.Exemplars.Mode, "store", "drop", "reject"))
	fmt.Fprintf(&b, "  max_entries: %d\n", *spec.Exemplars.MaxEntries)
	fmt.Fprintf(&b, "  retention: %s\n", yamlQuote(spec.Exemplars.Retention))

	if cl := spec.CardinalityLimits; cl != nil {
		b.WriteString("cardinality_limits:\n")
		if cl.MaxSeriesPerMetric > 0 {
			fmt.Fprintf(&b, "  max_series_per_metric: %d\n", cl.MaxSeriesPerMetric)
		}
		if cl.MaxValuesPerLabel > 0 {
			fmt.Fprintf(&b, "  max_values_per_label: %d\n", cl.MaxValuesPerLabel)
		}
		if cl.MaxLabelNamesPerSeries > 0 {
			fmt.Fprintf(&b, "  max_label_names_per_series: %d\n", cl.MaxLabelNamesPerSeries)
		}
		if cl.MaxLabelValueLen > 0 {
			fmt.Fprintf(&b, "  max_label_value_len: %d\n", cl.MaxLabelValueLen)
		}
		if len(cl.MetricLimits) > 0 {
			b.WriteString("  metric_limits:\n")
			keys := make([]string, 0, len(cl.MetricLimits))
			for k := range cl.MetricLimits {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				fmt.Fprintf(&b, "    %s: %d\n", yamlQuote(k), cl.MetricLimits[k])
			}
		}
	}

	if os := spec.ObjectStorage; os != nil {
		b.WriteString("object_storage:\n")
		fmt.Fprintf(&b, "  service: %s\n", yamlSafeEnum(os.Service, "s3", "gcs", "azblob", "oss", "cos", "fs"))
		if os.Bucket != "" {
			fmt.Fprintf(&b, "  bucket: %s\n", yamlQuote(os.Bucket))
		}
		if os.Endpoint != "" {
			fmt.Fprintf(&b, "  endpoint: %s\n", yamlQuote(os.Endpoint))
		}
		if os.Region != "" {
			fmt.Fprintf(&b, "  region: %s\n", yamlQuote(os.Region))
		}
		if os.Root != "" {
			fmt.Fprintf(&b, "  root: %s\n", yamlQuote(os.Root))
		}
		fmt.Fprintf(&b, "  credential_mode: %s\n", yamlSafeEnum(os.CredentialMode, "ambient", "file"))
		if os.CredentialMode == "file" && os.CredentialSecretRef != "" {
			fmt.Fprintf(&b, "  credential_ref: %s\n", yamlQuote(objectCredMount+"/credentials.json"))
		}
		if os.ServiceAccountName != "" {
			fmt.Fprintf(&b, "  service_account_name: %s\n", yamlQuote(os.ServiceAccountName))
		}
	}

	if auth := spec.Auth; auth != nil {
		b.WriteString("auth:\n")
		fmt.Fprintf(&b, "  mode: %s\n", yamlSafeEnum(auth.Mode, "oidc", "jwt", "trusted_gateway_mtls"))
		if auth.Issuer != "" {
			fmt.Fprintf(&b, "  issuer: %s\n", yamlQuote(auth.Issuer))
		}
		if auth.Audience != "" {
			fmt.Fprintf(&b, "  audience: %s\n", yamlQuote(auth.Audience))
		}
		if auth.JWKSURL != "" {
			fmt.Fprintf(&b, "  jwks_url: %s\n", yamlQuote(auth.JWKSURL))
		}
		if len(auth.RBACRoles) > 0 {
			b.WriteString("  rbac_roles:\n")
			roleNames := make([]string, 0, len(auth.RBACRoles))
			for k := range auth.RBACRoles {
				roleNames = append(roleNames, k)
			}
			sort.Strings(roleNames)
			for _, roleName := range roleNames {
				role := auth.RBACRoles[roleName]
				fmt.Fprintf(&b, "    %s:\n", yamlQuote(roleName))
				actions := append([]string(nil), role.Actions...)
				sort.Strings(actions)
				b.WriteString("      actions:\n")
				for _, action := range actions {
					fmt.Fprintf(&b, "        - %s\n", yamlQuote(action))
				}
				if len(role.LabelSelectors) > 0 {
					selectors := append([]string(nil), role.LabelSelectors...)
					sort.Strings(selectors)
					b.WriteString("      label_selectors:\n")
					for _, sel := range selectors {
						fmt.Fprintf(&b, "        - %s\n", yamlQuote(sel))
					}
				}
			}
		}
	}

	b.WriteString("hot_reload:\n")
	fmt.Fprintf(&b, "  enabled: %t\n", spec.HotReload.IsEnabled())
	fmt.Fprintf(&b, "  endpoint_path: %s\n", yamlQuote(spec.HotReload.EndpointPath))

	b.WriteString("ingest:\n")
	fmt.Fprintf(&b, "  replicas: %d\n", spec.Insert.ReplicasVal(api.DefaultInsertReplicas))
	fmt.Fprintf(&b, "  http_addr: %s\n", yamlQuote(fmt.Sprintf("0.0.0.0:%d", api.InsertHTTPPort)))
	fmt.Fprintf(&b, "  grpc_addr: %s\n", yamlQuote(fmt.Sprintf("0.0.0.0:%d", api.InsertGRPCPort)))

	b.WriteString("query:\n")
	fmt.Fprintf(&b, "  replicas: %d\n", spec.Select.ReplicasVal(api.DefaultSelectReplicas))
	fmt.Fprintf(&b, "  http_addr: %s\n", yamlQuote(fmt.Sprintf("0.0.0.0:%d", api.SelectHTTPPort)))

	yamlContent := b.String()
	sum := sha256.Sum256([]byte(yamlContent))
	return yamlContent, hex.EncodeToString(sum[:])
}

// BuildHeadlessService builds the headless storage Service for DNS SRV peer discovery.
func BuildHeadlessService(cluster *api.ZeroMetricsCluster) *api.Service {
	return &api.Service{
		TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: api.ObjectMeta{
			Name:            headlessServiceName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          commonLabels(cluster, "storage"),
			OwnerReferences: ownerReferences(cluster),
		},
		Spec: api.ServiceSpec{
			ClusterIP:                "None",
			PublishNotReadyAddresses: true,
			Selector:                 selectorLabels(cluster, "storage"),
			Ports: []api.ServicePort{
				{Name: "rpc", Port: api.StorageRPCPort, TargetPort: "rpc", Protocol: "TCP"},
				{Name: "http", Port: api.StorageHTTPPort, TargetPort: "http", Protocol: "TCP"},
			},
		},
	}
}

// BuildInsertService builds the ClusterIP Service exposing zm-insert HTTP/gRPC endpoints.
func BuildInsertService(cluster *api.ZeroMetricsCluster) *api.Service {
	return &api.Service{
		TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: api.ObjectMeta{
			Name:            insertServiceName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          commonLabels(cluster, "insert"),
			OwnerReferences: ownerReferences(cluster),
		},
		Spec: api.ServiceSpec{
			Type:     "ClusterIP",
			Selector: selectorLabels(cluster, "insert"),
			Ports: []api.ServicePort{
				{Name: "http", Port: api.InsertHTTPPort, TargetPort: "http", Protocol: "TCP"},
				{Name: "grpc", Port: api.InsertGRPCPort, TargetPort: "grpc", Protocol: "TCP"},
				{Name: "mgmt", Port: api.InsertMgmtPort, TargetPort: "mgmt", Protocol: "TCP"},
			},
		},
	}
}

// BuildSelectService builds the ClusterIP Service exposing zm-select PromQL endpoints.
func BuildSelectService(cluster *api.ZeroMetricsCluster) *api.Service {
	return &api.Service{
		TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: api.ObjectMeta{
			Name:            selectServiceName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          commonLabels(cluster, "select"),
			OwnerReferences: ownerReferences(cluster),
		},
		Spec: api.ServiceSpec{
			Type:     "ClusterIP",
			Selector: selectorLabels(cluster, "select"),
			Ports: []api.ServicePort{
				{Name: "http", Port: api.SelectHTTPPort, TargetPort: "http", Protocol: "TCP"},
				{Name: "mgmt", Port: api.SelectMgmtPort, TargetPort: "mgmt", Protocol: "TCP"},
			},
		},
	}
}

// BuildConfigMap builds the cluster ConfigMap carrying deployment.yaml and the SHA-256 configHash annotation.
func BuildConfigMap(cluster *api.ZeroMetricsCluster, yamlContent, configHash string) *api.ConfigMap {
	return &api.ConfigMap{
		TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		Metadata: api.ObjectMeta{
			Name:      configMapName(cluster.Metadata.Name),
			Namespace: cluster.Metadata.Namespace,
			Labels:    commonLabels(cluster, "config"),
			Annotations: map[string]string{
				api.AnnotationConfigHash: configHash,
			},
			OwnerReferences: ownerReferences(cluster),
		},
		Data: map[string]string{
			configMapFileKey: yamlContent,
		},
	}
}

func podTemplateAnnotations(spec api.ZeroMetricsClusterSpec, configHash string) map[string]string {
	if spec.HotReload.IsEnabled() {
		// Keep PodTemplate annotations invariant across ConfigMap updates so
		// Kubernetes does not force destructive pod restarts; live reload uses POST /-/reload.
		return map[string]string{
			api.AnnotationHotReload: "enabled",
		}
	}
	return map[string]string{
		api.AnnotationConfigHash: configHash,
	}
}

// BuildStorageStatefulSet constructs the Storage StatefulSet with explicit replica count for safe scale gating.
func BuildStorageStatefulSet(cluster *api.ZeroMetricsCluster, replicas int32, configHash string) *api.StatefulSet {
	spec := cluster.Spec
	spec.Default()

	mounts := []api.VolumeMount{
		{Name: "cluster-config", MountPath: "/etc/zerometrics/cluster", ReadOnly: true},
		{Name: "data", MountPath: "/var/lib/zerometrics"},
		{Name: "tmp", MountPath: "/tmp"},
	}
	volumes := []api.Volume{
		{
			Name:      "cluster-config",
			ConfigMap: &api.ConfigMapVolumeSource{Name: configMapName(cluster.Metadata.Name)},
		},
		{
			Name:     "tmp",
			EmptyDir: &api.EmptyDirVolumeSource{},
		},
	}
	if os := spec.ObjectStorage; os != nil && os.CredentialMode == "file" && os.CredentialSecretRef != "" {
		mounts = append(mounts, api.VolumeMount{
			Name:      "object-creds",
			MountPath: objectCredMount,
			ReadOnly:  true,
		})
		volumes = append(volumes, api.Volume{
			Name: "object-creds",
			Secret: &api.SecretVolumeSource{
				SecretName:  os.CredentialSecretRef,
				DefaultMode: api.Int32Ptr(0440),
			},
		})
	}

	var scName *string
	if strings.TrimSpace(spec.Storage.StorageClassName) != "" {
		v := strings.TrimSpace(spec.Storage.StorageClassName)
		scName = &v
	}

	return &api.StatefulSet{
		TypeMeta: api.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		Metadata: api.ObjectMeta{
			Name:            storageSTSName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          commonLabels(cluster, "storage"),
			OwnerReferences: ownerReferences(cluster),
		},
		Spec: api.StatefulSetSpec{
			ServiceName:         headlessServiceName(cluster.Metadata.Name),
			PodManagementPolicy: "Parallel",
			Replicas:            api.Int32Ptr(replicas),
			Selector:            &api.LabelSelector{MatchLabels: selectorLabels(cluster, "storage")},
			Template: api.PodTemplateSpec{
				Metadata: api.ObjectMeta{
					Labels:      commonLabels(cluster, "storage"),
					Annotations: podTemplateAnnotations(spec, configHash),
				},
				Spec: api.PodSpec{
					ServiceAccountName: serviceAccountName(spec),
					SecurityContext:    podSecurityContext(),
					Containers: []api.Container{
						{
							Name:            "zm-storage",
							Image:           spec.ImageRef(),
							ImagePullPolicy: "IfNotPresent",
							Command:         []string{"/usr/bin/zm-storage"},
							Args: []string{
								"--config", "/etc/zerometrics/cluster/" + configMapFileKey,
								"--node-id", "$(POD_NAME)",
								"--data-dir", "/var/lib/zerometrics",
								"--node-state-dir", "/var/lib/zerometrics/state",
								"--http-addr", fmt.Sprintf("0.0.0.0:%d", api.StorageHTTPPort),
							},
							Env: []api.EnvVar{
								{
									Name: "POD_NAME",
									ValueFrom: &api.EnvVarSource{
										FieldRef: &api.ObjectFieldSelector{FieldPath: "metadata.name"},
									},
								},
							},
							Ports: []api.ContainerPort{
								{Name: "rpc", ContainerPort: api.StorageRPCPort, Protocol: "TCP"},
								{Name: "http", ContainerPort: api.StorageHTTPPort, Protocol: "TCP"},
							},
							LivenessProbe: &api.Probe{
								HTTPGet:             &api.HTTPGetAction{Path: "/-/healthy", Port: "http"},
								InitialDelaySeconds: 15,
								PeriodSeconds:       15,
								TimeoutSeconds:      3,
							},
							ReadinessProbe: &api.Probe{
								HTTPGet:             &api.HTTPGetAction{Path: "/-/ready", Port: "http"},
								InitialDelaySeconds: 10,
								PeriodSeconds:       10,
								TimeoutSeconds:      3,
							},
							Resources:       spec.Storage.Resources,
							SecurityContext: containerSecurityContext(),
							VolumeMounts:    mounts,
						},
					},
					Volumes: volumes,
				},
			},
			VolumeClaimTemplates: []api.PersistentVolumeClaim{
				{
					Metadata: api.ObjectMeta{Name: "data"},
					Spec: api.PersistentVolumeClaimSpec{
						AccessModes:      []string{"ReadWriteOnce"},
						StorageClassName: scName,
						Resources: api.ResourceRequirements{
							Requests: map[string]string{
								"storage": spec.Storage.VolumeSize,
							},
						},
					},
				},
			},
		},
	}
}

// BuildInsertDeployment constructs the stateless zm-insert Deployment.
func BuildInsertDeployment(cluster *api.ZeroMetricsCluster, configHash string) *api.Deployment {
	spec := cluster.Spec
	spec.Default()

	return &api.Deployment{
		TypeMeta: api.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		Metadata: api.ObjectMeta{
			Name:            insertDeployName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          commonLabels(cluster, "insert"),
			OwnerReferences: ownerReferences(cluster),
		},
		Spec: api.DeploymentSpec{
			Replicas: api.Int32Ptr(spec.Insert.ReplicasVal(api.DefaultInsertReplicas)),
			Selector: &api.LabelSelector{MatchLabels: selectorLabels(cluster, "insert")},
			Template: api.PodTemplateSpec{
				Metadata: api.ObjectMeta{
					Labels:      commonLabels(cluster, "insert"),
					Annotations: podTemplateAnnotations(spec, configHash),
				},
				Spec: api.PodSpec{
					ServiceAccountName: serviceAccountName(spec),
					SecurityContext:    podSecurityContext(),
					Containers: []api.Container{
						{
							Name:            "zm-insert",
							Image:           spec.ImageRef(),
							ImagePullPolicy: "IfNotPresent",
							Command:         []string{"/usr/bin/zm-insert"},
							Args: []string{
								"--config", "/etc/zerometrics/cluster/" + configMapFileKey,
								"--node-id", "$(POD_NAME)",
								"--node-state-dir", "/var/lib/zerometrics/state",
								"--http-addr", fmt.Sprintf("0.0.0.0:%d", api.InsertHTTPPort),
								"--grpc-addr", fmt.Sprintf("0.0.0.0:%d", api.InsertGRPCPort),
							},
							Env: []api.EnvVar{
								{
									Name: "POD_NAME",
									ValueFrom: &api.EnvVarSource{
										FieldRef: &api.ObjectFieldSelector{FieldPath: "metadata.name"},
									},
								},
							},
							Ports: []api.ContainerPort{
								{Name: "http", ContainerPort: api.InsertHTTPPort, Protocol: "TCP"},
								{Name: "grpc", ContainerPort: api.InsertGRPCPort, Protocol: "TCP"},
								{Name: "mgmt", ContainerPort: api.InsertMgmtPort, Protocol: "TCP"},
							},
							LivenessProbe: &api.Probe{
								HTTPGet:             &api.HTTPGetAction{Path: "/-/healthy", Port: "http"},
								InitialDelaySeconds: 10,
								PeriodSeconds:       15,
								TimeoutSeconds:      3,
							},
							ReadinessProbe: &api.Probe{
								HTTPGet:             &api.HTTPGetAction{Path: "/-/ready", Port: "http"},
								InitialDelaySeconds: 5,
								PeriodSeconds:       10,
								TimeoutSeconds:      3,
							},
							Resources:       spec.Insert.Resources,
							SecurityContext: containerSecurityContext(),
							VolumeMounts: []api.VolumeMount{
								{Name: "cluster-config", MountPath: "/etc/zerometrics/cluster", ReadOnly: true},
								{Name: "state", MountPath: "/var/lib/zerometrics/state"},
								{Name: "tmp", MountPath: "/tmp"},
							},
						},
					},
					Volumes: []api.Volume{
						{Name: "cluster-config", ConfigMap: &api.ConfigMapVolumeSource{Name: configMapName(cluster.Metadata.Name)}},
						{Name: "state", EmptyDir: &api.EmptyDirVolumeSource{}},
						{Name: "tmp", EmptyDir: &api.EmptyDirVolumeSource{}},
					},
				},
			},
		},
	}
}

// BuildSelectDeployment constructs the stateless zm-select Deployment.
func BuildSelectDeployment(cluster *api.ZeroMetricsCluster, configHash string) *api.Deployment {
	spec := cluster.Spec
	spec.Default()

	return &api.Deployment{
		TypeMeta: api.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"},
		Metadata: api.ObjectMeta{
			Name:            selectDeployName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          commonLabels(cluster, "select"),
			OwnerReferences: ownerReferences(cluster),
		},
		Spec: api.DeploymentSpec{
			Replicas: api.Int32Ptr(spec.Select.ReplicasVal(api.DefaultSelectReplicas)),
			Selector: &api.LabelSelector{MatchLabels: selectorLabels(cluster, "select")},
			Template: api.PodTemplateSpec{
				Metadata: api.ObjectMeta{
					Labels:      commonLabels(cluster, "select"),
					Annotations: podTemplateAnnotations(spec, configHash),
				},
				Spec: api.PodSpec{
					ServiceAccountName: serviceAccountName(spec),
					SecurityContext:    podSecurityContext(),
					Containers: []api.Container{
						{
							Name:            "zm-select",
							Image:           spec.ImageRef(),
							ImagePullPolicy: "IfNotPresent",
							Command:         []string{"/usr/bin/zm-select"},
							Args: []string{
								"--config", "/etc/zerometrics/cluster/" + configMapFileKey,
								"--node-id", "$(POD_NAME)",
								"--node-state-dir", "/var/lib/zerometrics/state",
								"--http-addr", fmt.Sprintf("0.0.0.0:%d", api.SelectHTTPPort),
							},
							Env: []api.EnvVar{
								{
									Name: "POD_NAME",
									ValueFrom: &api.EnvVarSource{
										FieldRef: &api.ObjectFieldSelector{FieldPath: "metadata.name"},
									},
								},
							},
							Ports: []api.ContainerPort{
								{Name: "http", ContainerPort: api.SelectHTTPPort, Protocol: "TCP"},
								{Name: "mgmt", ContainerPort: api.SelectMgmtPort, Protocol: "TCP"},
							},
							LivenessProbe: &api.Probe{
								HTTPGet:             &api.HTTPGetAction{Path: "/-/healthy", Port: "http"},
								InitialDelaySeconds: 10,
								PeriodSeconds:       15,
								TimeoutSeconds:      3,
							},
							ReadinessProbe: &api.Probe{
								HTTPGet:             &api.HTTPGetAction{Path: "/-/ready", Port: "http"},
								InitialDelaySeconds: 5,
								PeriodSeconds:       10,
								TimeoutSeconds:      3,
							},
							Resources:       spec.Select.Resources,
							SecurityContext: containerSecurityContext(),
							VolumeMounts: []api.VolumeMount{
								{Name: "cluster-config", MountPath: "/etc/zerometrics/cluster", ReadOnly: true},
								{Name: "state", MountPath: "/var/lib/zerometrics/state"},
								{Name: "tmp", MountPath: "/tmp"},
							},
						},
					},
					Volumes: []api.Volume{
						{Name: "cluster-config", ConfigMap: &api.ConfigMapVolumeSource{Name: configMapName(cluster.Metadata.Name)}},
						{Name: "state", EmptyDir: &api.EmptyDirVolumeSource{}},
						{Name: "tmp", EmptyDir: &api.EmptyDirVolumeSource{}},
					},
				},
			},
		},
	}
}

func agentServiceAccountName(spec api.ZeroMetricsClusterSpec) string {
	if spec.Agent != nil && strings.TrimSpace(spec.Agent.ServiceAccountName) != "" {
		return strings.TrimSpace(spec.Agent.ServiceAccountName)
	}
	return serviceAccountName(spec)
}

// RenderAgentConfigYAML deterministically renders zeroagent.yaml auto-wired to
// http://<cluster>-insert:8428/api/v1/write along with its SHA-256 hex digest.
func RenderAgentConfigYAML(cluster *api.ZeroMetricsCluster) (string, string) {
	spec := cluster.Spec
	spec.Default()

	var agent api.AgentSpec
	if spec.Agent != nil {
		agent = *spec.Agent
	}

	var b strings.Builder
	fmt.Fprintf(&b, "http_addr: %s\n", yamlQuote(fmt.Sprintf("0.0.0.0:%d", api.AgentHTTPPort)))
	if agent.EnableOtlpGrpc {
		fmt.Fprintf(&b, "grpc_addr: %s\n", yamlQuote(fmt.Sprintf("0.0.0.0:%d", api.AgentGRPCPort)))
	}
	b.WriteString("spool_dir: \"/var/lib/zeroagent/spool\"\n")
	b.WriteString("io_engine: auto\n")

	b.WriteString("global:\n")
	fmt.Fprintf(&b, "  scrape_interval: %s\n", yamlQuote(agent.ScrapeInterval))
	b.WriteString("  external_labels:\n")
	fmt.Fprintf(&b, "    cluster: %s\n", yamlQuote(cluster.Metadata.Name))

	b.WriteString("cluster:\n")
	fmt.Fprintf(&b, "  members_count: %d\n", agent.ReplicasVal())
	fmt.Fprintf(&b, "  replication_factor: %d\n", agent.ReplicationFactorVal())

	b.WriteString("scrape_configs:\n")
	hasRawYAML := strings.TrimSpace(agent.ScrapeConfigsYAML) != ""
	if len(agent.ScrapeTargets) == 0 && !hasRawYAML {
		b.WriteString("  - job_name: \"zeroagent\"\n")
		b.WriteString("    metrics_path: \"/metrics\"\n")
		b.WriteString("    static_configs:\n")
		b.WriteString("      - targets:\n")
		fmt.Fprintf(&b, "          - %s\n", yamlQuote(fmt.Sprintf("127.0.0.1:%d", api.AgentHTTPPort)))
	}
	for _, job := range agent.ScrapeTargets {
		fmt.Fprintf(&b, "  - job_name: %s\n", yamlQuote(job.JobName))
		if job.MetricsPath != "" {
			fmt.Fprintf(&b, "    metrics_path: %s\n", yamlQuote(job.MetricsPath))
		}
		if job.Scheme != "" {
			fmt.Fprintf(&b, "    scheme: %s\n", yamlSafeEnum(job.Scheme, "http", "https"))
		}
		if job.ScrapeInterval != "" {
			fmt.Fprintf(&b, "    scrape_interval: %s\n", yamlQuote(job.ScrapeInterval))
		}
		b.WriteString("    static_configs:\n")
		b.WriteString("      - targets:\n")
		for _, tgt := range job.Targets {
			fmt.Fprintf(&b, "          - %s\n", yamlQuote(tgt))
		}
		if len(job.Labels) > 0 {
			b.WriteString("        labels:\n")
			lkeys := make([]string, 0, len(job.Labels))
			for k := range job.Labels {
				lkeys = append(lkeys, k)
			}
			sort.Strings(lkeys)
			for _, k := range lkeys {
				fmt.Fprintf(&b, "          %s: %s\n", yamlQuote(k), yamlQuote(job.Labels[k]))
			}
		}
	}
	if hasRawYAML && api.ValidateScrapeConfigsYAML(agent.ScrapeConfigsYAML) == nil {
		for _, line := range strings.Split(agent.ScrapeConfigsYAML, "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			b.WriteString("  ")
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}

	b.WriteString("remote_write:\n")
	fmt.Fprintf(&b, "  - url: %s\n", yamlQuote(AgentRemoteWriteURL(cluster)))
	fmt.Fprintf(&b, "    protocol: %s\n", yamlSafeEnum(agent.Protocol, "v2", "v1"))
	fmt.Fprintf(&b, "    compression: %s\n", yamlSafeEnum(agent.Compression, "zstd", "snappy"))
	b.WriteString("    send_exemplars: true\n")
	b.WriteString("    send_native_histograms: true\n")
	b.WriteString("    send_metadata: true\n")

	if len(agent.StreamAggr) > 0 {
		b.WriteString("stream_aggr:\n")
		for _, rule := range agent.StreamAggr {
			fmt.Fprintf(&b, "  - match: %s\n", yamlQuote(rule.Match))
			fmt.Fprintf(&b, "    interval: %s\n", yamlQuote(rule.Interval))
			b.WriteString("    outputs:\n")
			for _, out := range rule.Outputs {
				fmt.Fprintf(&b, "      - %s\n", yamlQuote(out))
			}
			if len(rule.By) > 0 {
				b.WriteString("    by:\n")
				for _, lbl := range rule.By {
					fmt.Fprintf(&b, "      - %s\n", yamlQuote(lbl))
				}
			}
			if len(rule.Without) > 0 {
				b.WriteString("    without:\n")
				for _, lbl := range rule.Without {
					fmt.Fprintf(&b, "      - %s\n", yamlQuote(lbl))
				}
			}
			fmt.Fprintf(&b, "    drop_input: %t\n", rule.DropInput)
			fmt.Fprintf(&b, "    keep_metric_names: %t\n", rule.KeepMetricNames)
		}
	}

	yamlContent := b.String()
	sum := sha256.Sum256([]byte(yamlContent))
	return yamlContent, hex.EncodeToString(sum[:])
}

// BuildAgentHeadlessService builds the headless <cluster>-agent Service for StatefulSet pod DNS and push ingest.
func BuildAgentHeadlessService(cluster *api.ZeroMetricsCluster) *api.Service {
	ports := []api.ServicePort{
		{Name: "http", Port: api.AgentHTTPPort, TargetPort: "http", Protocol: "TCP"},
	}
	if cluster.Spec.Agent != nil && cluster.Spec.Agent.EnableOtlpGrpc {
		ports = append(ports, api.ServicePort{
			Name: "grpc", Port: api.AgentGRPCPort, TargetPort: "grpc", Protocol: "TCP",
		})
	}
	return &api.Service{
		TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "Service"},
		Metadata: api.ObjectMeta{
			Name:            agentServiceName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          commonLabels(cluster, "agent"),
			OwnerReferences: ownerReferences(cluster),
		},
		Spec: api.ServiceSpec{
			ClusterIP:                "None",
			PublishNotReadyAddresses: true,
			Selector:                 selectorLabels(cluster, "agent"),
			Ports:                    ports,
		},
	}
}

// BuildAgentConfigMap builds the <cluster>-agent-config ConfigMap carrying zeroagent.yaml and its SHA-256 hash.
func BuildAgentConfigMap(cluster *api.ZeroMetricsCluster, yamlContent, configHash string) *api.ConfigMap {
	return &api.ConfigMap{
		TypeMeta: api.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		Metadata: api.ObjectMeta{
			Name:      agentConfigMapName(cluster.Metadata.Name),
			Namespace: cluster.Metadata.Namespace,
			Labels:    commonLabels(cluster, "agent"),
			Annotations: map[string]string{
				api.AnnotationConfigHash: configHash,
			},
			OwnerReferences: ownerReferences(cluster),
		},
		Data: map[string]string{
			agentConfigMapFileKey: yamlContent,
		},
	}
}

// BuildAgentStatefulSet constructs the <cluster>-agent StatefulSet with POD_NAME sharding and persistent spool PVCs.
func BuildAgentStatefulSet(cluster *api.ZeroMetricsCluster, configHash string) *api.StatefulSet {
	spec := cluster.Spec
	spec.Default()

	var agent api.AgentSpec
	if spec.Agent != nil {
		agent = *spec.Agent
	}
	replicas := agent.ReplicasVal()
	rf := agent.ReplicationFactorVal()

	args := []string{
		"--config", "/etc/zeroagent/" + agentConfigMapFileKey,
		"--http-addr", fmt.Sprintf("0.0.0.0:%d", api.AgentHTTPPort),
	}
	ports := []api.ContainerPort{
		{Name: "http", ContainerPort: api.AgentHTTPPort, Protocol: "TCP"},
	}
	if agent.EnableOtlpGrpc {
		args = append(args, "--grpc-addr", fmt.Sprintf("0.0.0.0:%d", api.AgentGRPCPort))
		ports = append(ports, api.ContainerPort{Name: "grpc", ContainerPort: api.AgentGRPCPort, Protocol: "TCP"})
	}
	args = append(args,
		"--spool-dir", "/var/lib/zeroagent/spool",
		"--cluster-members-count", fmt.Sprintf("%d", replicas),
		"--cluster-replication-factor", fmt.Sprintf("%d", rf),
	)

	var scName *string
	if strings.TrimSpace(agent.StorageClassName) != "" {
		v := strings.TrimSpace(agent.StorageClassName)
		scName = &v
	}

	return &api.StatefulSet{
		TypeMeta: api.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		Metadata: api.ObjectMeta{
			Name:            agentSTSName(cluster.Metadata.Name),
			Namespace:       cluster.Metadata.Namespace,
			Labels:          commonLabels(cluster, "agent"),
			OwnerReferences: ownerReferences(cluster),
		},
		Spec: api.StatefulSetSpec{
			ServiceName:         agentServiceName(cluster.Metadata.Name),
			PodManagementPolicy: "Parallel",
			Replicas:            api.Int32Ptr(replicas),
			Selector:            &api.LabelSelector{MatchLabels: selectorLabels(cluster, "agent")},
			Template: api.PodTemplateSpec{
				Metadata: api.ObjectMeta{
					Labels:      commonLabels(cluster, "agent"),
					Annotations: podTemplateAnnotations(spec, configHash),
				},
				Spec: api.PodSpec{
					ServiceAccountName: agentServiceAccountName(spec),
					SecurityContext:    podSecurityContext(),
					Containers: []api.Container{
						{
							Name:            "zeroagent",
							Image:           agent.ImageRef(spec.Version),
							ImagePullPolicy: "IfNotPresent",
							Command:         []string{"/usr/bin/zeroagent"},
							Args:            args,
							Env: []api.EnvVar{
								{
									Name: "POD_NAME",
									ValueFrom: &api.EnvVarSource{
										FieldRef: &api.ObjectFieldSelector{FieldPath: "metadata.name"},
									},
								},
							},
							Ports: ports,
							LivenessProbe: &api.Probe{
								HTTPGet:             &api.HTTPGetAction{Path: "/-/healthy", Port: "http"},
								InitialDelaySeconds: 5,
								PeriodSeconds:       15,
								TimeoutSeconds:      3,
							},
							ReadinessProbe: &api.Probe{
								HTTPGet:             &api.HTTPGetAction{Path: "/-/ready", Port: "http"},
								InitialDelaySeconds: 5,
								PeriodSeconds:       10,
								TimeoutSeconds:      3,
							},
							Resources:       agent.Resources,
							SecurityContext: containerSecurityContext(),
							VolumeMounts: []api.VolumeMount{
								{Name: "agent-config", MountPath: "/etc/zeroagent", ReadOnly: true},
								{Name: "spool", MountPath: "/var/lib/zeroagent/spool"},
								{Name: "tmp", MountPath: "/tmp"},
							},
						},
					},
					Volumes: []api.Volume{
						{Name: "agent-config", ConfigMap: &api.ConfigMapVolumeSource{Name: agentConfigMapName(cluster.Metadata.Name)}},
						{Name: "tmp", EmptyDir: &api.EmptyDirVolumeSource{}},
					},
				},
			},
			VolumeClaimTemplates: []api.PersistentVolumeClaim{
				{
					Metadata: api.ObjectMeta{Name: "spool"},
					Spec: api.PersistentVolumeClaimSpec{
						AccessModes:      []string{"ReadWriteOnce"},
						StorageClassName: scName,
						Resources: api.ResourceRequirements{
							Requests: map[string]string{
								"storage": agent.SpoolVolumeSize,
							},
						},
					},
				},
			},
		},
	}
}
