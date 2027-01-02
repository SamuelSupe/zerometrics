package api

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	Group      = "zerometrics.io"
	Version    = "v1alpha1"
	APIVersion = Group + "/" + Version
	Kind       = "ZeroMetricsCluster"
	ListKind   = "ZeroMetricsClusterList"
	Resource   = "zerometricsclusters"

	DefaultImage   = "ghcr.io/samuelsupe/zerometrics"
	DefaultVersion = "0.7.0"

	DefaultStorageReplicas int32 = 3
	DefaultInsertReplicas  int32 = 2
	DefaultSelectReplicas  int32 = 2
	DefaultVolumeSize            = "100Gi"

	DefaultReplicationFactor int32 = 3
	DefaultWriteMode               = "quorum"

	DefaultDiscoveryMode         = "dns_srv"
	DefaultDiscoveryPollInterval = int64(5000)
	DefaultDiscoveryLeaseTTL     = int64(30000)
	DefaultRebalanceTimeoutSecs  = int64(600)
	DefaultExemplarMode          = "store"
	DefaultExemplarMaxEntries    = int64(100000)
	DefaultExemplarRetention     = "1h"
	DefaultHotReloadEndpointPath = "/-/reload"
	DefaultObjectCredentialMode  = "ambient"
	DefaultAuthMode              = "jwt"

	DefaultAgentImage             = "ghcr.io/samuelsupe/zeroagent"
	DefaultAgentReplicas          = int32(1)
	DefaultAgentReplicationFactor = int32(1)
	DefaultAgentSpoolVolumeSize   = "10Gi"
	DefaultAgentScrapeInterval    = "15s"
	DefaultAgentProtocol          = "v2"
	DefaultAgentCompression       = "zstd"

	StorageRPCPort  int32 = 9400
	StorageHTTPPort int32 = 9430
	InsertHTTPPort  int32 = 8428
	InsertGRPCPort  int32 = 4317
	InsertMgmtPort  int32 = 9440
	SelectHTTPPort  int32 = 8429
	SelectMgmtPort  int32 = 9442
	AgentHTTPPort   int32 = 8429
	AgentGRPCPort   int32 = 4317

	AnnotationConfigHash = "zerometrics.io/config-hash"
	AnnotationHotReload  = "zerometrics.io/hot-reload"
)

// ClusterPhase represents the lifecycle phase of a ZeroMetricsCluster.
type ClusterPhase string

const (
	PhasePending     ClusterPhase = "Pending"
	PhaseReconciling ClusterPhase = "Reconciling"
	PhaseScaling     ClusterPhase = "Scaling"
	PhaseResharding  ClusterPhase = "Resharding"
	PhaseReady       ClusterPhase = "Ready"
	PhaseDegraded    ClusterPhase = "Degraded"
)

// Int32Ptr returns a pointer to v.
func Int32Ptr(v int32) *int32 { return &v }

// Int64Ptr returns a pointer to v.
func Int64Ptr(v int64) *int64 { return &v }

// BoolPtr returns a pointer to v.
func BoolPtr(v bool) *bool { return &v }

// BoolVal dereferences p or returns def if p is nil.
func BoolVal(p *bool, def bool) bool {
	if p == nil {
		return def
	}
	return *p
}

// TypeMeta identifies an API resource kind and version.
type TypeMeta struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
}

// ObjectMeta holds standard Kubernetes object metadata.
type ObjectMeta struct {
	Name            string            `json:"name,omitempty"`
	Namespace       string            `json:"namespace,omitempty"`
	UID             string            `json:"uid,omitempty"`
	ResourceVersion string            `json:"resourceVersion,omitempty"`
	Generation      int64             `json:"generation,omitempty"`
	Labels          map[string]string `json:"labels,omitempty"`
	Annotations     map[string]string `json:"annotations,omitempty"`
	OwnerReferences []OwnerReference  `json:"ownerReferences,omitempty"`
}

// OwnerReference links a managed Kubernetes resource back to its owning ZeroMetricsCluster.
type OwnerReference struct {
	APIVersion         string `json:"apiVersion"`
	Kind               string `json:"kind"`
	Name               string `json:"name"`
	UID                string `json:"uid"`
	Controller         *bool  `json:"controller,omitempty"`
	BlockOwnerDeletion *bool  `json:"blockOwnerDeletion,omitempty"`
}

// ListMeta describes metadata for Kubernetes list responses.
type ListMeta struct {
	ResourceVersion string `json:"resourceVersion,omitempty"`
	Continue        string `json:"continue,omitempty"`
}

// ZeroMetricsCluster is the Schema for the zerometricsclusters API.
type ZeroMetricsCluster struct {
	TypeMeta `json:",inline"`
	Metadata ObjectMeta               `json:"metadata,omitempty"`
	Spec     ZeroMetricsClusterSpec   `json:"spec,omitempty"`
	Status   ZeroMetricsClusterStatus `json:"status,omitempty"`
}

// ZeroMetricsClusterList contains a list of ZeroMetricsCluster resources.
type ZeroMetricsClusterList struct {
	TypeMeta `json:",inline"`
	Metadata ListMeta             `json:"metadata,omitempty"`
	Items    []ZeroMetricsCluster `json:"items"`
}

// ZeroMetricsClusterSpec defines the desired state of a ZeroMetricsCluster.
type ZeroMetricsClusterSpec struct {
	Version           string                 `json:"version,omitempty"`
	Image             string                 `json:"image,omitempty"`
	Storage           StorageSpec            `json:"storage,omitempty"`
	Insert            WorkloadSpec           `json:"insert,omitempty"`
	Select            WorkloadSpec           `json:"select,omitempty"`
	ReplicationFactor *int32                 `json:"replicationFactor,omitempty"`
	WriteMode         string                 `json:"writeMode,omitempty"`
	Discovery         DiscoverySpec          `json:"discovery,omitempty"`
	Autoscale         AutoscaleSpec          `json:"autoscale,omitempty"`
	Exemplars         ExemplarsSpec          `json:"exemplars,omitempty"`
	CardinalityLimits *CardinalityLimitsSpec `json:"cardinalityLimits,omitempty"`
	ObjectStorage     *ObjectStorageSpec     `json:"objectStorage,omitempty"`
	Auth              *AuthSpec              `json:"auth,omitempty"`
	HotReload         HotReloadSpec          `json:"hotReload,omitempty"`
	Agent             *AgentSpec             `json:"agent,omitempty"`
}

// AgentSpec configures an optional Operator-managed zeroagent StatefulSet tier
// that scrapes targets with consistent-hash sharding and pushes to <cluster>-insert via Remote Write.
type AgentSpec struct {
	Enabled            bool                  `json:"enabled,omitempty"`
	Image              string                `json:"image,omitempty"`
	Replicas           *int32                `json:"replicas,omitempty"`
	ReplicationFactor  *int32                `json:"replicationFactor,omitempty"`
	StorageClassName   string                `json:"storageClassName,omitempty"`
	SpoolVolumeSize    string                `json:"spoolVolumeSize,omitempty"`
	Resources          ResourceRequirements  `json:"resources,omitempty"`
	ScrapeInterval     string                `json:"scrapeInterval,omitempty"`
	EnableOtlpGrpc     bool                  `json:"enableOtlpGrpc,omitempty"`
	Protocol           string                `json:"protocol,omitempty"`
	Compression        string                `json:"compression,omitempty"`
	ServiceAccountName string                `json:"serviceAccountName,omitempty"`
	ScrapeTargets      []AgentScrapeTarget   `json:"scrapeTargets,omitempty"`
	ScrapeConfigsYAML  string                `json:"scrapeConfigsYAML,omitempty"`
	StreamAggr         []AgentStreamAggrRule `json:"streamAggr,omitempty"`
}

// IsEnabled reports whether the managed zeroagent tier is enabled.
func (a *AgentSpec) IsEnabled() bool { return a != nil && a.Enabled }

// ReplicasVal returns the resolved zeroagent StatefulSet replica count.
func (a AgentSpec) ReplicasVal() int32 {
	if a.Replicas == nil {
		return DefaultAgentReplicas
	}
	return *a.Replicas
}

// ReplicationFactorVal returns the resolved scrape sharding replication factor.
func (a AgentSpec) ReplicationFactorVal() int32 {
	if a.ReplicationFactor == nil {
		return DefaultAgentReplicationFactor
	}
	return *a.ReplicationFactor
}

// ImageRef returns the full container image reference for zeroagent, appending clusterVersion
// if a.Image does not already include an explicit tag or digest.
func (a AgentSpec) ImageRef(clusterVersion string) string {
	img := strings.TrimSpace(a.Image)
	if img == "" {
		img = DefaultAgentImage
	}
	if strings.Contains(img, "@") || strings.LastIndex(img, ":") > strings.LastIndex(img, "/") {
		return img
	}
	ver := strings.TrimSpace(clusterVersion)
	if ver == "" {
		ver = DefaultVersion
	}
	return img + ":" + ver
}

// AgentScrapeTarget defines a structured static scrape job for zeroagent.
type AgentScrapeTarget struct {
	JobName        string            `json:"jobName"`
	Targets        []string          `json:"targets"`
	MetricsPath    string            `json:"metricsPath,omitempty"`
	Scheme         string            `json:"scheme,omitempty"`
	ScrapeInterval string            `json:"scrapeInterval,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
}

// AgentStreamAggrRule defines an edge stream aggregation rule for zeroagent.
type AgentStreamAggrRule struct {
	Match           string   `json:"match"`
	Interval        string   `json:"interval"`
	Outputs         []string `json:"outputs"`
	By              []string `json:"by,omitempty"`
	Without         []string `json:"without,omitempty"`
	DropInput       bool     `json:"dropInput,omitempty"`
	KeepMetricNames bool     `json:"keepMetricNames,omitempty"`
}

// StorageSpec configures the stateful storage tier.
type StorageSpec struct {
	Replicas         *int32               `json:"replicas,omitempty"`
	Resources        ResourceRequirements `json:"resources,omitempty"`
	StorageClassName string               `json:"storageClassName,omitempty"`
	VolumeSize       string               `json:"volumeSize,omitempty"`
	Zones            []string             `json:"zones,omitempty"`
}

// ReplicasVal returns the resolved storage replica count.
func (s StorageSpec) ReplicasVal() int32 {
	if s.Replicas == nil {
		return DefaultStorageReplicas
	}
	return *s.Replicas
}

// WorkloadSpec configures a stateless gateway Deployment tier (insert or select).
type WorkloadSpec struct {
	Replicas  *int32               `json:"replicas,omitempty"`
	Resources ResourceRequirements `json:"resources,omitempty"`
}

// ReplicasVal returns the resolved workload replica count.
func (w WorkloadSpec) ReplicasVal(def int32) int32 {
	if w.Replicas == nil {
		return def
	}
	return *w.Replicas
}

// ResourceRequirements mirrors Kubernetes container CPU/memory requests and limits.
type ResourceRequirements struct {
	Requests map[string]string `json:"requests,omitempty"`
	Limits   map[string]string `json:"limits,omitempty"`
}

// DiscoverySpec configures dynamic peer discovery.
type DiscoverySpec struct {
	Mode           string   `json:"mode,omitempty"`
	PollIntervalMs int64    `json:"pollIntervalMs,omitempty"`
	LeaseTtlMs     int64    `json:"leaseTtlMs,omitempty"`
	Seeds          []string `json:"seeds,omitempty"`
}

// AutoscaleSpec configures online resharding and safe scale-in draining.
type AutoscaleSpec struct {
	Enabled                 *bool `json:"enabled,omitempty"`
	AutoReshard             *bool `json:"autoReshard,omitempty"`
	DrainBeforeShrink       *bool `json:"drainBeforeShrink,omitempty"`
	RebalanceTimeoutSeconds int64 `json:"rebalanceTimeoutSeconds,omitempty"`
}

// IsEnabled reports whether autoscale coordination is enabled.
func (a AutoscaleSpec) IsEnabled() bool { return BoolVal(a.Enabled, true) }

// IsAutoReshard reports whether automatic resharding is enabled.
func (a AutoscaleSpec) IsAutoReshard() bool {
	return a.IsEnabled() && BoolVal(a.AutoReshard, true)
}

// IsDrainBeforeShrink reports whether departing storage pods must drain before StatefulSet shrink.
func (a AutoscaleSpec) IsDrainBeforeShrink() bool {
	return BoolVal(a.DrainBeforeShrink, true)
}

// ExemplarsSpec configures exemplar handling and retention.
type ExemplarsSpec struct {
	Mode       string `json:"mode,omitempty"`
	MaxEntries *int64 `json:"maxEntries,omitempty"`
	Retention  string `json:"retention,omitempty"`
}

// CardinalityLimitsSpec configures global and per-metric cardinality limits.
type CardinalityLimitsSpec struct {
	MaxSeriesPerMetric     int64            `json:"maxSeriesPerMetric,omitempty"`
	MaxValuesPerLabel      int64            `json:"maxValuesPerLabel,omitempty"`
	MaxLabelNamesPerSeries int64            `json:"maxLabelNamesPerSeries,omitempty"`
	MaxLabelValueLen       int64            `json:"maxLabelValueLen,omitempty"`
	MetricLimits           map[string]int64 `json:"metricLimits,omitempty"`
}

// ObjectStorageSpec configures cold-tier object storage and IAM/file credentials.
type ObjectStorageSpec struct {
	Service             string `json:"service,omitempty"`
	Bucket              string `json:"bucket,omitempty"`
	Endpoint            string `json:"endpoint,omitempty"`
	Region              string `json:"region,omitempty"`
	Root                string `json:"root,omitempty"`
	CredentialMode      string `json:"credentialMode,omitempty"`
	CredentialSecretRef string `json:"credentialSecretRef,omitempty"`
	ServiceAccountName  string `json:"serviceAccountName,omitempty"`
}

// AuthSpec configures OIDC/JWT/mTLS authentication and label-scoped RBAC roles.
type AuthSpec struct {
	Mode      string                  `json:"mode,omitempty"`
	Issuer    string                  `json:"issuer,omitempty"`
	Audience  string                  `json:"audience,omitempty"`
	JWKSURL   string                  `json:"jwksUrl,omitempty"`
	RBACRoles map[string]RBACRoleSpec `json:"rbacRoles,omitempty"`
}

// RBACRoleSpec binds allowed actions and PromQL label selectors to a role.
type RBACRoleSpec struct {
	Actions        []string `json:"actions,omitempty"`
	LabelSelectors []string `json:"labelSelectors,omitempty"`
}

// HotReloadSpec configures live HTTP config reload without pod restarts.
type HotReloadSpec struct {
	Enabled      *bool  `json:"enabled,omitempty"`
	EndpointPath string `json:"endpointPath,omitempty"`
}

// IsEnabled reports whether live HTTP hot-reload is enabled.
func (h HotReloadSpec) IsEnabled() bool { return BoolVal(h.Enabled, true) }

// ZeroMetricsClusterStatus defines the observed state of a ZeroMetricsCluster.
type ZeroMetricsClusterStatus struct {
	Phase                ClusterPhase   `json:"phase,omitempty"`
	ObservedGeneration   int64          `json:"observedGeneration,omitempty"`
	ReadyStorageReplicas int32          `json:"readyStorageReplicas,omitempty"`
	ReadyInsertReplicas  int32          `json:"readyInsertReplicas,omitempty"`
	ReadySelectReplicas  int32          `json:"readySelectReplicas,omitempty"`
	ReadyAgentReplicas   int32          `json:"readyAgentReplicas,omitempty"`
	ConfigHash           string         `json:"configHash,omitempty"`
	AgentConfigHash      string         `json:"agentConfigHash,omitempty"`
	ReshardStatus        *ReshardStatus `json:"reshardStatus,omitempty"`
	Conditions           []Condition    `json:"conditions,omitempty"`
}

// ReshardStatus tracks an active or completed online cluster reshard operation.
type ReshardStatus struct {
	Phase              string `json:"phase,omitempty"`
	OperationID        string `json:"operationId,omitempty"`
	Direction          string `json:"direction,omitempty"`
	FromReplicas       int32  `json:"fromReplicas,omitempty"`
	TargetReplicas     int32  `json:"targetReplicas,omitempty"`
	TotalSlotMoves     int64  `json:"totalSlotMoves,omitempty"`
	CompletedSlotMoves int64  `json:"completedSlotMoves,omitempty"`
	BytesMigrated      int64  `json:"bytesMigrated,omitempty"`
	Message            string `json:"message,omitempty"`
	LastTransitionTime string `json:"lastTransitionTime,omitempty"`
}

// Condition follows standard Kubernetes status condition conventions.
type Condition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason,omitempty"`
	Message            string `json:"message,omitempty"`
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	LastTransitionTime string `json:"lastTransitionTime,omitempty"`
}

// SetCondition upserts a condition by Type, preserving LastTransitionTime when Status is unchanged.
func (s *ZeroMetricsClusterStatus) SetCondition(cond Condition, now time.Time) {
	ts := now.UTC().Format(time.RFC3339)
	for i := range s.Conditions {
		if s.Conditions[i].Type == cond.Type {
			if s.Conditions[i].Status == cond.Status && s.Conditions[i].LastTransitionTime != "" {
				cond.LastTransitionTime = s.Conditions[i].LastTransitionTime
			} else if cond.LastTransitionTime == "" {
				cond.LastTransitionTime = ts
			}
			s.Conditions[i] = cond
			return
		}
	}
	if cond.LastTransitionTime == "" {
		cond.LastTransitionTime = ts
	}
	s.Conditions = append(s.Conditions, cond)
}

// Default populates unset optional fields with production defaults without masking explicit invalid values.
func (s *ZeroMetricsClusterSpec) Default() {
	if strings.TrimSpace(s.Image) == "" {
		s.Image = DefaultImage
	}
	if strings.TrimSpace(s.Version) == "" {
		s.Version = DefaultVersion
	}
	if s.Storage.Replicas == nil {
		s.Storage.Replicas = Int32Ptr(DefaultStorageReplicas)
	}
	if strings.TrimSpace(s.Storage.VolumeSize) == "" {
		s.Storage.VolumeSize = DefaultVolumeSize
	}
	if s.Insert.Replicas == nil {
		s.Insert.Replicas = Int32Ptr(DefaultInsertReplicas)
	}
	if s.Select.Replicas == nil {
		s.Select.Replicas = Int32Ptr(DefaultSelectReplicas)
	}
	if s.ReplicationFactor == nil {
		s.ReplicationFactor = Int32Ptr(DefaultReplicationFactor)
	}
	if strings.TrimSpace(s.WriteMode) == "" {
		s.WriteMode = DefaultWriteMode
	}
	if strings.TrimSpace(s.Discovery.Mode) == "" {
		s.Discovery.Mode = DefaultDiscoveryMode
	}
	if s.Discovery.PollIntervalMs == 0 {
		s.Discovery.PollIntervalMs = DefaultDiscoveryPollInterval
	}
	if s.Discovery.LeaseTtlMs == 0 {
		s.Discovery.LeaseTtlMs = DefaultDiscoveryLeaseTTL
	}
	if s.Autoscale.Enabled == nil {
		s.Autoscale.Enabled = BoolPtr(true)
	}
	if s.Autoscale.AutoReshard == nil {
		s.Autoscale.AutoReshard = BoolPtr(true)
	}
	if s.Autoscale.DrainBeforeShrink == nil {
		s.Autoscale.DrainBeforeShrink = BoolPtr(true)
	}
	if s.Autoscale.RebalanceTimeoutSeconds == 0 {
		s.Autoscale.RebalanceTimeoutSeconds = DefaultRebalanceTimeoutSecs
	}
	if strings.TrimSpace(s.Exemplars.Mode) == "" {
		s.Exemplars.Mode = DefaultExemplarMode
	}
	if s.Exemplars.MaxEntries == nil {
		s.Exemplars.MaxEntries = Int64Ptr(DefaultExemplarMaxEntries)
	}
	if strings.TrimSpace(s.Exemplars.Retention) == "" {
		s.Exemplars.Retention = DefaultExemplarRetention
	}
	if s.ObjectStorage != nil && strings.TrimSpace(s.ObjectStorage.CredentialMode) == "" {
		s.ObjectStorage.CredentialMode = DefaultObjectCredentialMode
	}
	if s.Auth != nil && strings.TrimSpace(s.Auth.Mode) == "" {
		s.Auth.Mode = DefaultAuthMode
	}
	if s.HotReload.Enabled == nil {
		s.HotReload.Enabled = BoolPtr(true)
	}
	if strings.TrimSpace(s.HotReload.EndpointPath) == "" {
		s.HotReload.EndpointPath = DefaultHotReloadEndpointPath
	}
	if a := s.Agent; a != nil {
		if strings.TrimSpace(a.Image) == "" {
			a.Image = DefaultAgentImage
		}
		if a.Replicas == nil {
			a.Replicas = Int32Ptr(DefaultAgentReplicas)
		}
		if a.ReplicationFactor == nil {
			a.ReplicationFactor = Int32Ptr(DefaultAgentReplicationFactor)
		}
		if strings.TrimSpace(a.SpoolVolumeSize) == "" {
			a.SpoolVolumeSize = DefaultAgentSpoolVolumeSize
		}
		if strings.TrimSpace(a.ScrapeInterval) == "" {
			a.ScrapeInterval = DefaultAgentScrapeInterval
		}
		if strings.TrimSpace(a.Protocol) == "" {
			a.Protocol = DefaultAgentProtocol
		}
		if strings.TrimSpace(a.Compression) == "" {
			if a.Protocol == "v1" {
				a.Compression = "snappy"
			} else {
				a.Compression = DefaultAgentCompression
			}
		}
	}
}

// HasControlChar reports whether s contains ASCII control characters (including CR, LF, TAB, NUL, DEL),
// C1 control characters, or Unicode line/paragraph separators that can break YAML/HTTP framing.
func HasControlChar(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) || r == '\u2028' || r == '\u2029' {
			return true
		}
	}
	return false
}

// HasWhitespaceOrControl reports whether s contains control characters or ASCII whitespace.
func HasWhitespaceOrControl(s string) bool {
	if HasControlChar(s) {
		return true
	}
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r' || s[i] == '\v' || s[i] == '\f' {
			return true
		}
	}
	return false
}

// IsValidDNS1123Label validates a strict Kubernetes DNS-1123 label (e.g. namespace, cluster name).
func IsValidDNS1123Label(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isDigit && c != '-' {
			return false
		}
		if (i == 0 || i == len(s)-1) && c == '-' {
			return false
		}
	}
	return true
}

// IsValidDNS1123Subdomain validates a strict Kubernetes DNS-1123 subdomain (e.g. Secret, StorageClass, Event name).
func IsValidDNS1123Subdomain(s string) bool {
	if len(s) == 0 || len(s) > 253 {
		return false
	}
	labels := strings.Split(s, ".")
	for _, lbl := range labels {
		if !IsValidDNS1123Label(lbl) {
			return false
		}
	}
	return true
}

// Validate checks both ZeroMetricsCluster metadata identifiers and its specification.
func (c *ZeroMetricsCluster) Validate() error {
	var errs []string
	if !IsValidDNS1123Label(c.Metadata.Name) {
		errs = append(errs, fmt.Sprintf("metadata.name must be a valid DNS-1123 label (got %q)", c.Metadata.Name))
	}
	if c.Metadata.Namespace != "" && !IsValidDNS1123Label(c.Metadata.Namespace) {
		errs = append(errs, fmt.Sprintf("metadata.namespace must be a valid DNS-1123 label (got %q)", c.Metadata.Namespace))
	}
	if err := c.Spec.Validate(); err != nil {
		errs = append(errs, err.Error())
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

// Validate checks all invariants of ZeroMetricsClusterSpec and returns a joined error if invalid.
func (s *ZeroMetricsClusterSpec) Validate() error {
	var errs []string

	if strings.TrimSpace(s.Image) == "" || HasWhitespaceOrControl(s.Image) {
		errs = append(errs, fmt.Sprintf("spec.image must be non-empty without control characters or whitespace (got %q)", s.Image))
	}
	if strings.TrimSpace(s.Version) == "" || HasWhitespaceOrControl(s.Version) {
		errs = append(errs, fmt.Sprintf("spec.version must be non-empty without control characters or whitespace (got %q)", s.Version))
	}

	storageReplicas := s.Storage.ReplicasVal()
	if storageReplicas < 3 {
		errs = append(errs, fmt.Sprintf("spec.storage.replicas must be >= 3 (got %d)", storageReplicas))
	}
	if strings.TrimSpace(s.Storage.VolumeSize) == "" || HasWhitespaceOrControl(s.Storage.VolumeSize) {
		errs = append(errs, "spec.storage.volumeSize must not be empty or contain control characters/whitespace")
	}
	if s.Storage.StorageClassName != "" {
		sc := strings.TrimSpace(s.Storage.StorageClassName)
		if HasControlChar(s.Storage.StorageClassName) || !IsValidDNS1123Subdomain(sc) {
			errs = append(errs, fmt.Sprintf("spec.storage.storageClassName must be a valid DNS-1123 subdomain (got %q)", s.Storage.StorageClassName))
		}
	}
	for i, z := range s.Storage.Zones {
		if strings.TrimSpace(z) == "" || HasWhitespaceOrControl(z) || len(z) > 128 {
			errs = append(errs, fmt.Sprintf("spec.storage.zones[%d] must be non-empty without control characters or whitespace (got %q)", i, z))
		}
	}
	validateResources := func(field string, req ResourceRequirements) {
		for k, v := range req.Requests {
			if strings.TrimSpace(k) == "" || HasControlChar(k) || HasControlChar(v) {
				errs = append(errs, fmt.Sprintf("%s.requests contains invalid control characters", field))
			}
		}
		for k, v := range req.Limits {
			if strings.TrimSpace(k) == "" || HasControlChar(k) || HasControlChar(v) {
				errs = append(errs, fmt.Sprintf("%s.limits contains invalid control characters", field))
			}
		}
	}
	validateResources("spec.storage.resources", s.Storage.Resources)
	validateResources("spec.insert.resources", s.Insert.Resources)
	validateResources("spec.select.resources", s.Select.Resources)

	insertReplicas := s.Insert.ReplicasVal(DefaultInsertReplicas)
	if insertReplicas < 1 {
		errs = append(errs, fmt.Sprintf("spec.insert.replicas must be >= 1 (got %d)", insertReplicas))
	}
	selectReplicas := s.Select.ReplicasVal(DefaultSelectReplicas)
	if selectReplicas < 1 {
		errs = append(errs, fmt.Sprintf("spec.select.replicas must be >= 1 (got %d)", selectReplicas))
	}

	rf := DefaultReplicationFactor
	if s.ReplicationFactor != nil {
		rf = *s.ReplicationFactor
	}
	if rf < 1 {
		errs = append(errs, fmt.Sprintf("spec.replicationFactor must be >= 1 (got %d)", rf))
	} else if storageReplicas >= 3 && rf > storageReplicas {
		errs = append(errs, fmt.Sprintf("spec.replicationFactor (%d) cannot exceed spec.storage.replicas (%d)", rf, storageReplicas))
	}

	switch s.WriteMode {
	case "quorum", "all", "async", "fast":
	default:
		errs = append(errs, fmt.Sprintf("spec.writeMode must be one of quorum|all|async|fast (got %q)", s.WriteMode))
	}

	switch s.Discovery.Mode {
	case "dns_srv":
	case "seeds":
		if len(s.Discovery.Seeds) == 0 {
			errs = append(errs, "spec.discovery.seeds must not be empty when spec.discovery.mode is seeds")
		}
	default:
		errs = append(errs, fmt.Sprintf("spec.discovery.mode must be dns_srv or seeds (got %q)", s.Discovery.Mode))
	}
	if len(s.Discovery.Seeds) > 4096 {
		errs = append(errs, fmt.Sprintf("spec.discovery.seeds exceeds maximum of 4096 entries (got %d)", len(s.Discovery.Seeds)))
	}
	for i, seed := range s.Discovery.Seeds {
		if strings.TrimSpace(seed) == "" || HasWhitespaceOrControl(seed) || len(seed) > 512 {
			errs = append(errs, fmt.Sprintf("spec.discovery.seeds[%d] must be non-empty without control characters or whitespace (got %q)", i, seed))
		}
	}
	if s.Discovery.PollIntervalMs < 500 {
		errs = append(errs, fmt.Sprintf("spec.discovery.pollIntervalMs must be >= 500 (got %d)", s.Discovery.PollIntervalMs))
	}
	if s.Discovery.LeaseTtlMs < 1000 || s.Discovery.LeaseTtlMs <= s.Discovery.PollIntervalMs {
		errs = append(errs, fmt.Sprintf("spec.discovery.leaseTtlMs (%d) must be >= 1000 and > pollIntervalMs (%d)", s.Discovery.LeaseTtlMs, s.Discovery.PollIntervalMs))
	}

	if s.Autoscale.RebalanceTimeoutSeconds < 10 {
		errs = append(errs, fmt.Sprintf("spec.autoscale.rebalanceTimeoutSeconds must be >= 10 (got %d)", s.Autoscale.RebalanceTimeoutSeconds))
	}

	switch s.Exemplars.Mode {
	case "store", "drop", "reject":
	default:
		errs = append(errs, fmt.Sprintf("spec.exemplars.mode must be one of store|drop|reject (got %q)", s.Exemplars.Mode))
	}
	if s.Exemplars.MaxEntries != nil && *s.Exemplars.MaxEntries < 0 {
		errs = append(errs, fmt.Sprintf("spec.exemplars.maxEntries must be >= 0 (got %d)", *s.Exemplars.MaxEntries))
	}
	if s.Exemplars.Retention != "" {
		if HasWhitespaceOrControl(s.Exemplars.Retention) {
			errs = append(errs, fmt.Sprintf("spec.exemplars.retention must not contain control characters or whitespace (got %q)", s.Exemplars.Retention))
		} else if err := validateDuration(s.Exemplars.Retention); err != nil {
			errs = append(errs, fmt.Sprintf("spec.exemplars.retention is invalid: %v", err))
		}
	}

	if cl := s.CardinalityLimits; cl != nil {
		if cl.MaxSeriesPerMetric < 0 {
			errs = append(errs, fmt.Sprintf("spec.cardinalityLimits.maxSeriesPerMetric must be >= 0 (got %d)", cl.MaxSeriesPerMetric))
		}
		if cl.MaxValuesPerLabel < 0 {
			errs = append(errs, fmt.Sprintf("spec.cardinalityLimits.maxValuesPerLabel must be >= 0 (got %d)", cl.MaxValuesPerLabel))
		}
		if cl.MaxLabelNamesPerSeries < 0 {
			errs = append(errs, fmt.Sprintf("spec.cardinalityLimits.maxLabelNamesPerSeries must be >= 0 (got %d)", cl.MaxLabelNamesPerSeries))
		}
		if cl.MaxLabelValueLen < 0 {
			errs = append(errs, fmt.Sprintf("spec.cardinalityLimits.maxLabelValueLen must be >= 0 (got %d)", cl.MaxLabelValueLen))
		}
		metricNames := make([]string, 0, len(cl.MetricLimits))
		for k := range cl.MetricLimits {
			metricNames = append(metricNames, k)
		}
		sort.Strings(metricNames)
		for _, k := range metricNames {
			if strings.TrimSpace(k) == "" || HasWhitespaceOrControl(k) || len(k) > 256 {
				errs = append(errs, fmt.Sprintf("spec.cardinalityLimits.metricLimits contains invalid metric name %q", k))
			}
			if cl.MetricLimits[k] < 1 {
				errs = append(errs, fmt.Sprintf("spec.cardinalityLimits.metricLimits[%q] must be >= 1 (got %d)", k, cl.MetricLimits[k]))
			}
		}
	}

	if os := s.ObjectStorage; os != nil {
		if HasWhitespaceOrControl(os.Bucket) {
			errs = append(errs, fmt.Sprintf("spec.objectStorage.bucket must not contain control characters or whitespace (got %q)", os.Bucket))
		}
		if HasWhitespaceOrControl(os.Region) {
			errs = append(errs, fmt.Sprintf("spec.objectStorage.region must not contain control characters or whitespace (got %q)", os.Region))
		}
		if HasControlChar(os.Root) {
			errs = append(errs, fmt.Sprintf("spec.objectStorage.root must not contain control characters (got %q)", os.Root))
		}
		if os.Endpoint != "" {
			if HasWhitespaceOrControl(os.Endpoint) {
				errs = append(errs, fmt.Sprintf("spec.objectStorage.endpoint must not contain control characters or whitespace (got %q)", os.Endpoint))
			} else if u, err := url.Parse(os.Endpoint); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
				errs = append(errs, fmt.Sprintf("spec.objectStorage.endpoint must be a valid http(s) URL (got %q)", os.Endpoint))
			}
		}
		if os.CredentialSecretRef != "" {
			if HasControlChar(os.CredentialSecretRef) || !IsValidDNS1123Subdomain(os.CredentialSecretRef) {
				errs = append(errs, fmt.Sprintf("spec.objectStorage.credentialSecretRef must be a valid DNS-1123 subdomain (got %q)", os.CredentialSecretRef))
			}
		}
		if os.ServiceAccountName != "" {
			sa := strings.TrimSpace(os.ServiceAccountName)
			if HasControlChar(os.ServiceAccountName) || !IsValidDNS1123Subdomain(sa) {
				errs = append(errs, fmt.Sprintf("spec.objectStorage.serviceAccountName must be a valid DNS-1123 subdomain (got %q)", os.ServiceAccountName))
			}
		}
		switch os.Service {
		case "s3", "gcs", "azblob", "oss", "cos":
			if strings.TrimSpace(os.Bucket) == "" {
				errs = append(errs, fmt.Sprintf("spec.objectStorage.bucket is required for service %q", os.Service))
			}
			if (os.Service == "oss" || os.Service == "cos") && strings.TrimSpace(os.Endpoint) == "" {
				errs = append(errs, fmt.Sprintf("spec.objectStorage.endpoint is required for service %q", os.Service))
			}
		case "fs":
			if strings.TrimSpace(os.Root) == "" || !strings.HasPrefix(os.Root, "/") || strings.Contains(os.Root, "..") {
				errs = append(errs, fmt.Sprintf("spec.objectStorage.root must be an absolute path without '..' for service fs (got %q)", os.Root))
			}
		default:
			errs = append(errs, fmt.Sprintf("spec.objectStorage.service must be one of s3|gcs|azblob|oss|cos|fs (got %q)", os.Service))
		}
		switch os.CredentialMode {
		case "ambient":
		case "file":
			if os.Service != "fs" && strings.TrimSpace(os.CredentialSecretRef) == "" {
				errs = append(errs, "spec.objectStorage.credentialSecretRef is required when credentialMode is file")
			}
		default:
			errs = append(errs, fmt.Sprintf("spec.objectStorage.credentialMode must be ambient or file (got %q)", os.CredentialMode))
		}
	}

	if auth := s.Auth; auth != nil {
		if HasControlChar(auth.Issuer) {
			errs = append(errs, fmt.Sprintf("spec.auth.issuer must not contain control characters (got %q)", auth.Issuer))
		}
		if HasControlChar(auth.Audience) {
			errs = append(errs, fmt.Sprintf("spec.auth.audience must not contain control characters (got %q)", auth.Audience))
		}
		if auth.JWKSURL != "" && HasWhitespaceOrControl(auth.JWKSURL) {
			errs = append(errs, fmt.Sprintf("spec.auth.jwksUrl must not contain control characters or whitespace (got %q)", auth.JWKSURL))
		}
		switch auth.Mode {
		case "oidc":
			if strings.TrimSpace(auth.Issuer) == "" {
				errs = append(errs, "spec.auth.issuer is required when spec.auth.mode is oidc")
			}
			if strings.TrimSpace(auth.JWKSURL) == "" {
				errs = append(errs, "spec.auth.jwksUrl is required when spec.auth.mode is oidc")
			} else if !strings.HasPrefix(auth.JWKSURL, "https://") && !strings.HasPrefix(auth.JWKSURL, "http://") && !strings.HasPrefix(auth.JWKSURL, "file://") {
				errs = append(errs, fmt.Sprintf("spec.auth.jwksUrl must use https://, http://, or file:// (got %q)", auth.JWKSURL))
			} else if _, err := url.Parse(auth.JWKSURL); err != nil {
				errs = append(errs, fmt.Sprintf("spec.auth.jwksUrl is not a valid URL: %v", err))
			}
		case "jwt", "trusted_gateway_mtls":
		default:
			errs = append(errs, fmt.Sprintf("spec.auth.mode must be one of oidc|jwt|trusted_gateway_mtls (got %q)", auth.Mode))
		}

		roleNames := make([]string, 0, len(auth.RBACRoles))
		for name := range auth.RBACRoles {
			roleNames = append(roleNames, name)
		}
		sort.Strings(roleNames)
		for _, name := range roleNames {
			role := auth.RBACRoles[name]
			if strings.TrimSpace(name) == "" || HasControlChar(name) {
				errs = append(errs, fmt.Sprintf("spec.auth.rbacRoles contains invalid role name %q", name))
			}
			if len(role.Actions) == 0 {
				errs = append(errs, fmt.Sprintf("spec.auth.rbacRoles[%q].actions must not be empty", name))
			}
			for _, action := range role.Actions {
				if HasControlChar(action) {
					errs = append(errs, fmt.Sprintf("spec.auth.rbacRoles[%q] action contains control characters", name))
					continue
				}
				switch strings.ToLower(strings.TrimSpace(action)) {
				case "read", "write", "admin", "platform":
				default:
					errs = append(errs, fmt.Sprintf("spec.auth.rbacRoles[%q] has unsupported action %q", name, action))
				}
			}
			for _, sel := range role.LabelSelectors {
				if HasControlChar(sel) {
					errs = append(errs, fmt.Sprintf("spec.auth.rbacRoles[%q] labelSelector contains control characters", name))
				}
			}
		}
	}

	if s.HotReload.IsEnabled() {
		ep := s.HotReload.EndpointPath
		if !strings.HasPrefix(ep, "/") {
			errs = append(errs, fmt.Sprintf("spec.hotReload.endpointPath must start with '/' (got %q)", ep))
		} else if HasWhitespaceOrControl(ep) || len(ep) > 256 ||
			strings.Contains(ep, "..") || strings.Contains(ep, "//") ||
			strings.ContainsAny(ep, "?#\\") {
			errs = append(errs, fmt.Sprintf("spec.hotReload.endpointPath contains disallowed path characters or traversal (got %q)", ep))
		}
	}

	if a := s.Agent; a != nil && a.Enabled {
		if strings.TrimSpace(a.Image) == "" || HasWhitespaceOrControl(a.Image) {
			errs = append(errs, fmt.Sprintf("spec.agent.image must be non-empty without control characters or whitespace (got %q)", a.Image))
		}
		agentReplicas := a.ReplicasVal()
		if agentReplicas < 1 {
			errs = append(errs, fmt.Sprintf("spec.agent.replicas must be >= 1 (got %d)", agentReplicas))
		}
		agentRF := a.ReplicationFactorVal()
		if agentRF < 1 {
			errs = append(errs, fmt.Sprintf("spec.agent.replicationFactor must be >= 1 (got %d)", agentRF))
		} else if agentReplicas >= 1 && agentRF > agentReplicas {
			errs = append(errs, fmt.Sprintf("spec.agent.replicationFactor (%d) cannot exceed spec.agent.replicas (%d)", agentRF, agentReplicas))
		}
		if a.StorageClassName != "" {
			sc := strings.TrimSpace(a.StorageClassName)
			if HasControlChar(a.StorageClassName) || !IsValidDNS1123Subdomain(sc) {
				errs = append(errs, fmt.Sprintf("spec.agent.storageClassName must be a valid DNS-1123 subdomain (got %q)", a.StorageClassName))
			}
		}
		if strings.TrimSpace(a.SpoolVolumeSize) == "" || HasWhitespaceOrControl(a.SpoolVolumeSize) {
			errs = append(errs, "spec.agent.spoolVolumeSize must not be empty or contain control characters/whitespace")
		}
		validateResources("spec.agent.resources", a.Resources)
		if strings.TrimSpace(a.ScrapeInterval) == "" || HasWhitespaceOrControl(a.ScrapeInterval) {
			errs = append(errs, fmt.Sprintf("spec.agent.scrapeInterval must not be empty or contain control characters/whitespace (got %q)", a.ScrapeInterval))
		} else if err := validateDuration(a.ScrapeInterval); err != nil {
			errs = append(errs, fmt.Sprintf("spec.agent.scrapeInterval is invalid: %v", err))
		}
		switch a.Protocol {
		case "v2", "v1":
		default:
			errs = append(errs, fmt.Sprintf("spec.agent.protocol must be v2 or v1 (got %q)", a.Protocol))
		}
		switch a.Compression {
		case "zstd", "snappy":
		default:
			errs = append(errs, fmt.Sprintf("spec.agent.compression must be zstd or snappy (got %q)", a.Compression))
		}
		if a.ServiceAccountName != "" {
			sa := strings.TrimSpace(a.ServiceAccountName)
			if HasControlChar(a.ServiceAccountName) || !IsValidDNS1123Subdomain(sa) {
				errs = append(errs, fmt.Sprintf("spec.agent.serviceAccountName must be a valid DNS-1123 subdomain (got %q)", a.ServiceAccountName))
			}
		}
		if len(a.ScrapeTargets) > 1024 {
			errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets exceeds maximum of 1024 jobs (got %d)", len(a.ScrapeTargets)))
		}
		for i, job := range a.ScrapeTargets {
			if strings.TrimSpace(job.JobName) == "" || HasWhitespaceOrControl(job.JobName) || len(job.JobName) > 128 {
				errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].jobName must be non-empty without control characters or whitespace (got %q)", i, job.JobName))
			}
			if len(job.Targets) == 0 {
				errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].targets must not be empty", i))
			}
			if len(job.Targets) > 4096 {
				errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].targets exceeds maximum of 4096 entries", i))
			}
			for j, tgt := range job.Targets {
				if strings.TrimSpace(tgt) == "" || HasWhitespaceOrControl(tgt) || len(tgt) > 512 {
					errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].targets[%d] must be non-empty without control characters or whitespace (got %q)", i, j, tgt))
				}
			}
			if job.MetricsPath != "" {
				mp := job.MetricsPath
				if !strings.HasPrefix(mp, "/") || HasWhitespaceOrControl(mp) || len(mp) > 256 ||
					strings.Contains(mp, "..") || strings.Contains(mp, "//") || strings.ContainsAny(mp, "#\\") {
					errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].metricsPath contains disallowed path characters or traversal (got %q)", i, mp))
				}
			}
			if job.Scheme != "" && job.Scheme != "http" && job.Scheme != "https" {
				errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].scheme must be http or https (got %q)", i, job.Scheme))
			}
			if job.ScrapeInterval != "" {
				if HasWhitespaceOrControl(job.ScrapeInterval) {
					errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].scrapeInterval must not contain control characters or whitespace (got %q)", i, job.ScrapeInterval))
				} else if err := validateDuration(job.ScrapeInterval); err != nil {
					errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].scrapeInterval is invalid: %v", i, err))
				}
			}
			if len(job.Labels) > 0 {
				lkeys := make([]string, 0, len(job.Labels))
				for k := range job.Labels {
					lkeys = append(lkeys, k)
				}
				sort.Strings(lkeys)
				for _, k := range lkeys {
					if strings.TrimSpace(k) == "" || HasWhitespaceOrControl(k) || len(k) > 256 {
						errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].labels contains invalid label key %q", i, k))
					}
					if HasControlChar(job.Labels[k]) || len(job.Labels[k]) > 1024 {
						errs = append(errs, fmt.Sprintf("spec.agent.scrapeTargets[%d].labels[%q] contains invalid control characters or exceeds length limit", i, k))
					}
				}
			}
		}
		if a.ScrapeConfigsYAML != "" {
			if err := ValidateScrapeConfigsYAML(a.ScrapeConfigsYAML); err != nil {
				errs = append(errs, fmt.Sprintf("spec.agent.scrapeConfigsYAML is invalid: %v", err))
			}
		}
		if len(a.StreamAggr) > 256 {
			errs = append(errs, fmt.Sprintf("spec.agent.streamAggr exceeds maximum of 256 rules (got %d)", len(a.StreamAggr)))
		}
		for i, rule := range a.StreamAggr {
			if strings.TrimSpace(rule.Match) == "" || HasControlChar(rule.Match) || len(rule.Match) > 512 {
				errs = append(errs, fmt.Sprintf("spec.agent.streamAggr[%d].match must be non-empty without control characters", i))
			}
			if strings.TrimSpace(rule.Interval) == "" || HasWhitespaceOrControl(rule.Interval) {
				errs = append(errs, fmt.Sprintf("spec.agent.streamAggr[%d].interval must be non-empty without control characters or whitespace", i))
			} else if err := validateDuration(rule.Interval); err != nil {
				errs = append(errs, fmt.Sprintf("spec.agent.streamAggr[%d].interval is invalid: %v", i, err))
			}
			if len(rule.Outputs) == 0 {
				errs = append(errs, fmt.Sprintf("spec.agent.streamAggr[%d].outputs must not be empty", i))
			}
			for j, out := range rule.Outputs {
				if !isValidStreamAggrOutput(out) {
					errs = append(errs, fmt.Sprintf("spec.agent.streamAggr[%d].outputs[%d] has unsupported output %q", i, j, out))
				}
			}
			if len(rule.By) > 0 && len(rule.Without) > 0 {
				errs = append(errs, fmt.Sprintf("spec.agent.streamAggr[%d] cannot set both by and without", i))
			}
			for j, lbl := range rule.By {
				if strings.TrimSpace(lbl) == "" || HasWhitespaceOrControl(lbl) || len(lbl) > 128 {
					errs = append(errs, fmt.Sprintf("spec.agent.streamAggr[%d].by[%d] is invalid (%q)", i, j, lbl))
				}
			}
			for j, lbl := range rule.Without {
				if strings.TrimSpace(lbl) == "" || HasWhitespaceOrControl(lbl) || len(lbl) > 128 {
					errs = append(errs, fmt.Sprintf("spec.agent.streamAggr[%d].without[%d] is invalid (%q)", i, j, lbl))
				}
			}
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("invalid ZeroMetricsCluster spec: %s", strings.Join(errs, "; "))
	}
	return nil
}

// ValidateScrapeConfigsYAML enforces strict framing and anti-injection invariants on raw
// scrape_configs YAML snippets embedded under top-level `scrape_configs:`.
func ValidateScrapeConfigsYAML(raw string) error {
	if len(raw) > 256*1024 {
		return fmt.Errorf("exceeds maximum size of 256 KiB")
	}
	for _, r := range raw {
		if r == '\n' {
			continue
		}
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) || r == '\u2028' || r == '\u2029' {
			return fmt.Errorf("contains disallowed control character U+%04X", r)
		}
	}
	lines := strings.Split(raw, "\n")
	sawItem := false
	for idx, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if trimmed == "---" || trimmed == "..." ||
			strings.HasPrefix(trimmed, "--- ") || strings.HasPrefix(trimmed, "... ") ||
			strings.HasPrefix(trimmed, "%") {
			return fmt.Errorf("line %d contains disallowed YAML document marker or directive", idx+1)
		}
		if !strings.HasPrefix(line, " ") {
			if line != "-" && !strings.HasPrefix(line, "- ") {
				return fmt.Errorf("line %d must start a YAML sequence item ('- ') rather than an unindented mapping key", idx+1)
			}
			sawItem = true
		} else if !sawItem {
			return fmt.Errorf("line %d is indented before the first YAML sequence item ('- ')", idx+1)
		}
	}
	if !sawItem && strings.TrimSpace(raw) != "" {
		return fmt.Errorf("must contain at least one scrape_configs sequence item starting with '- '")
	}
	return nil
}

func isValidStreamAggrOutput(out string) bool {
	if strings.TrimSpace(out) == "" || HasWhitespaceOrControl(out) {
		return false
	}
	switch out {
	case "sum_samples", "avg", "min", "max", "count_samples", "count_series", "increase", "total":
		return true
	}
	if strings.HasPrefix(out, "quantiles(") && strings.HasSuffix(out, ")") {
		inner := strings.TrimSuffix(strings.TrimPrefix(out, "quantiles("), ")")
		if inner == "" {
			return false
		}
		for _, part := range strings.Split(inner, ",") {
			v, err := strconv.ParseFloat(part, 64)
			if err != nil || v < 0 || v > 1 {
				return false
			}
		}
		return true
	}
	return false
}

// ImageRef returns the full container image reference "<image>:<version>".
func (s ZeroMetricsClusterSpec) ImageRef() string {
	img := s.Image
	if img == "" {
		img = DefaultImage
	}
	ver := s.Version
	if ver == "" {
		ver = DefaultVersion
	}
	return img + ":" + ver
}

func validateDuration(raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fmt.Errorf("empty duration")
	}
	if strings.HasSuffix(raw, "d") {
		days, err := strconv.ParseInt(strings.TrimSuffix(raw, "d"), 10, 64)
		if err != nil || days <= 0 {
			return fmt.Errorf("invalid day duration %q", raw)
		}
		return nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return err
	}
	if d <= 0 {
		return fmt.Errorf("duration must be positive (got %q)", raw)
	}
	return nil
}

// --- Core & Apps Kubernetes Resource Types (pure stdlib) ---

// LabelSelector matches Kubernetes pod labels.
type LabelSelector struct {
	MatchLabels map[string]string `json:"matchLabels,omitempty"`
}

// SeccompProfile configures pod/container seccomp profile.
type SeccompProfile struct {
	Type string `json:"type"`
}

// Capabilities drops or adds Linux capabilities.
type Capabilities struct {
	Drop []string `json:"drop,omitempty"`
}

// PodSecurityContext holds pod-level security attributes.
type PodSecurityContext struct {
	RunAsNonRoot   *bool           `json:"runAsNonRoot,omitempty"`
	RunAsUser      *int64          `json:"runAsUser,omitempty"`
	RunAsGroup     *int64          `json:"runAsGroup,omitempty"`
	FSGroup        *int64          `json:"fsGroup,omitempty"`
	SeccompProfile *SeccompProfile `json:"seccompProfile,omitempty"`
}

// SecurityContext holds container-level security attributes.
type SecurityContext struct {
	AllowPrivilegeEscalation *bool         `json:"allowPrivilegeEscalation,omitempty"`
	ReadOnlyRootFilesystem   *bool         `json:"readOnlyRootFilesystem,omitempty"`
	Capabilities             *Capabilities `json:"capabilities,omitempty"`
}

// EnvVar represents an environment variable in a container.
type EnvVar struct {
	Name      string        `json:"name"`
	Value     string        `json:"value,omitempty"`
	ValueFrom *EnvVarSource `json:"valueFrom,omitempty"`
}

// EnvVarSource selects a value from a pod field.
type EnvVarSource struct {
	FieldRef *ObjectFieldSelector `json:"fieldRef,omitempty"`
}

// ObjectFieldSelector selects a field from the pod metadata.
type ObjectFieldSelector struct {
	FieldPath string `json:"fieldPath"`
}

// ContainerPort exposes a network port on a container.
type ContainerPort struct {
	Name          string `json:"name,omitempty"`
	ContainerPort int32  `json:"containerPort"`
	Protocol      string `json:"protocol,omitempty"`
}

// HTTPGetAction describes an HTTP probe request.
type HTTPGetAction struct {
	Path string `json:"path"`
	Port string `json:"port"`
}

// Probe describes a liveness/readiness health check.
type Probe struct {
	HTTPGet             *HTTPGetAction `json:"httpGet,omitempty"`
	InitialDelaySeconds int32          `json:"initialDelaySeconds,omitempty"`
	PeriodSeconds       int32          `json:"periodSeconds,omitempty"`
	TimeoutSeconds      int32          `json:"timeoutSeconds,omitempty"`
	FailureThreshold    int32          `json:"failureThreshold,omitempty"`
}

// VolumeMount mounts a named volume inside a container.
type VolumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

// Container represents a Kubernetes container spec.
type Container struct {
	Name            string               `json:"name"`
	Image           string               `json:"image"`
	ImagePullPolicy string               `json:"imagePullPolicy,omitempty"`
	Command         []string             `json:"command,omitempty"`
	Args            []string             `json:"args,omitempty"`
	Env             []EnvVar             `json:"env,omitempty"`
	Ports           []ContainerPort      `json:"ports,omitempty"`
	LivenessProbe   *Probe               `json:"livenessProbe,omitempty"`
	ReadinessProbe  *Probe               `json:"readinessProbe,omitempty"`
	Resources       ResourceRequirements `json:"resources,omitempty"`
	SecurityContext *SecurityContext     `json:"securityContext,omitempty"`
	VolumeMounts    []VolumeMount        `json:"volumeMounts,omitempty"`
}

// ConfigMapVolumeSource mounts a ConfigMap as a volume.
type ConfigMapVolumeSource struct {
	Name string `json:"name"`
}

// SecretVolumeSource mounts a Secret as a volume.
type SecretVolumeSource struct {
	SecretName  string `json:"secretName"`
	DefaultMode *int32 `json:"defaultMode,omitempty"`
}

// EmptyDirVolumeSource mounts an ephemeral emptyDir volume.
type EmptyDirVolumeSource struct{}

// Volume represents a pod volume definition.
type Volume struct {
	Name      string                 `json:"name"`
	ConfigMap *ConfigMapVolumeSource `json:"configMap,omitempty"`
	Secret    *SecretVolumeSource    `json:"secret,omitempty"`
	EmptyDir  *EmptyDirVolumeSource  `json:"emptyDir,omitempty"`
}

// PodSpec describes a Kubernetes Pod specification.
type PodSpec struct {
	ServiceAccountName string              `json:"serviceAccountName,omitempty"`
	SecurityContext    *PodSecurityContext `json:"securityContext,omitempty"`
	Containers         []Container         `json:"containers"`
	Volumes            []Volume            `json:"volumes,omitempty"`
}

// PodTemplateSpec describes the pods managed by a StatefulSet or Deployment.
type PodTemplateSpec struct {
	Metadata ObjectMeta `json:"metadata,omitempty"`
	Spec     PodSpec    `json:"spec"`
}

// PersistentVolumeClaimSpec requests persistent disk storage.
type PersistentVolumeClaimSpec struct {
	AccessModes      []string             `json:"accessModes,omitempty"`
	StorageClassName *string              `json:"storageClassName,omitempty"`
	Resources        ResourceRequirements `json:"resources,omitempty"`
}

// PersistentVolumeClaim represents a volumeClaimTemplate entry.
type PersistentVolumeClaim struct {
	Metadata ObjectMeta                `json:"metadata,omitempty"`
	Spec     PersistentVolumeClaimSpec `json:"spec"`
}

// StatefulSet represents an apps/v1 StatefulSet.
type StatefulSet struct {
	TypeMeta `json:",inline"`
	Metadata ObjectMeta        `json:"metadata,omitempty"`
	Spec     StatefulSetSpec   `json:"spec"`
	Status   StatefulSetStatus `json:"status,omitempty"`
}

// StatefulSetSpec describes desired StatefulSet state.
type StatefulSetSpec struct {
	ServiceName          string                  `json:"serviceName"`
	PodManagementPolicy  string                  `json:"podManagementPolicy,omitempty"`
	Replicas             *int32                  `json:"replicas,omitempty"`
	Selector             *LabelSelector          `json:"selector"`
	Template             PodTemplateSpec         `json:"template"`
	VolumeClaimTemplates []PersistentVolumeClaim `json:"volumeClaimTemplates,omitempty"`
}

// ReplicasVal returns the StatefulSet's desired replicas.
func (s StatefulSetSpec) ReplicasVal() int32 {
	if s.Replicas == nil {
		return 0
	}
	return *s.Replicas
}

// StatefulSetStatus holds observed StatefulSet replica counts.
type StatefulSetStatus struct {
	Replicas        int32 `json:"replicas,omitempty"`
	ReadyReplicas   int32 `json:"readyReplicas,omitempty"`
	CurrentReplicas int32 `json:"currentReplicas,omitempty"`
	UpdatedReplicas int32 `json:"updatedReplicas,omitempty"`
}

// Deployment represents an apps/v1 Deployment.
type Deployment struct {
	TypeMeta `json:",inline"`
	Metadata ObjectMeta       `json:"metadata,omitempty"`
	Spec     DeploymentSpec   `json:"spec"`
	Status   DeploymentStatus `json:"status,omitempty"`
}

// DeploymentSpec describes desired Deployment state.
type DeploymentSpec struct {
	Replicas *int32          `json:"replicas,omitempty"`
	Selector *LabelSelector  `json:"selector"`
	Template PodTemplateSpec `json:"template"`
}

// ReplicasVal returns the Deployment's desired replicas.
func (d DeploymentSpec) ReplicasVal() int32 {
	if d.Replicas == nil {
		return 0
	}
	return *d.Replicas
}

// DeploymentStatus holds observed Deployment replica counts.
type DeploymentStatus struct {
	Replicas          int32 `json:"replicas,omitempty"`
	ReadyReplicas     int32 `json:"readyReplicas,omitempty"`
	AvailableReplicas int32 `json:"availableReplicas,omitempty"`
	UpdatedReplicas   int32 `json:"updatedReplicas,omitempty"`
}

// ServicePort exposes a Service port mapping.
type ServicePort struct {
	Name       string `json:"name,omitempty"`
	Port       int32  `json:"port"`
	TargetPort string `json:"targetPort,omitempty"`
	Protocol   string `json:"protocol,omitempty"`
}

// ServiceSpec describes a Kubernetes Service.
type ServiceSpec struct {
	Type                     string            `json:"type,omitempty"`
	ClusterIP                string            `json:"clusterIP,omitempty"`
	PublishNotReadyAddresses bool              `json:"publishNotReadyAddresses,omitempty"`
	Selector                 map[string]string `json:"selector,omitempty"`
	Ports                    []ServicePort     `json:"ports,omitempty"`
}

// Service represents a core v1 Service.
type Service struct {
	TypeMeta `json:",inline"`
	Metadata ObjectMeta  `json:"metadata,omitempty"`
	Spec     ServiceSpec `json:"spec"`
}

// ConfigMap represents a core v1 ConfigMap.
type ConfigMap struct {
	TypeMeta `json:",inline"`
	Metadata ObjectMeta        `json:"metadata,omitempty"`
	Data     map[string]string `json:"data,omitempty"`
}

// PodCondition represents a condition on a Pod.
type PodCondition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
}

// PodStatus describes the runtime status of a Pod.
type PodStatus struct {
	Phase      string         `json:"phase,omitempty"`
	PodIP      string         `json:"podIP,omitempty"`
	Conditions []PodCondition `json:"conditions,omitempty"`
}

// IsReady reports whether the Pod is Running with Ready=True.
func (p Pod) IsReady() bool {
	if p.Status.Phase != "Running" {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == "Ready" && c.Status == "True" {
			return true
		}
	}
	return false
}

// Pod represents a core v1 Pod.
type Pod struct {
	TypeMeta `json:",inline"`
	Metadata ObjectMeta `json:"metadata,omitempty"`
	Spec     PodSpec    `json:"spec,omitempty"`
	Status   PodStatus  `json:"status,omitempty"`
}

// PodList contains a list of Pods.
type PodList struct {
	TypeMeta `json:",inline"`
	Metadata ListMeta `json:"metadata,omitempty"`
	Items    []Pod    `json:"items"`
}

// ObjectReference identifies an object involved in a Kubernetes Event.
type ObjectReference struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	Name       string `json:"name,omitempty"`
	UID        string `json:"uid,omitempty"`
}

// EventSource identifies the component generating an Event.
type EventSource struct {
	Component string `json:"component,omitempty"`
}

// Event represents a core v1 Event.
type Event struct {
	TypeMeta       `json:",inline"`
	Metadata       ObjectMeta      `json:"metadata,omitempty"`
	InvolvedObject ObjectReference `json:"involvedObject"`
	Reason         string          `json:"reason"`
	Message        string          `json:"message"`
	Type           string          `json:"type"`
	Source         EventSource     `json:"source,omitempty"`
	FirstTimestamp string          `json:"firstTimestamp,omitempty"`
	LastTimestamp  string          `json:"lastTimestamp,omitempty"`
	Count          int32           `json:"count,omitempty"`
}

// K8sStatus mirrors Kubernetes metav1.Status error payloads.
type K8sStatus struct {
	Status  string `json:"status,omitempty"`
	Message string `json:"message,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Code    int    `json:"code,omitempty"`
}

// WatchEvent wraps a single streaming watch frame from the Kubernetes API server.
type WatchEvent struct {
	Type   string          `json:"type"`
	Object json.RawMessage `json:"object"`
}
