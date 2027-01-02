package api

import (
	"strings"
	"testing"
)

func TestSpecDefaultAndValidate_Valid(t *testing.T) {
	spec := ZeroMetricsClusterSpec{}
	spec.Default()

	if err := spec.Validate(); err != nil {
		t.Fatalf("expected default spec to be valid, got: %v", err)
	}
	if spec.Storage.ReplicasVal() != 3 {
		t.Fatalf("expected default storage replicas=3, got %d", spec.Storage.ReplicasVal())
	}
	if spec.WriteMode != "quorum" {
		t.Fatalf("expected default writeMode=quorum, got %q", spec.WriteMode)
	}
	if !spec.HotReload.IsEnabled() || spec.HotReload.EndpointPath != "/-/reload" {
		t.Fatalf("unexpected hotReload defaults: %+v", spec.HotReload)
	}
	if !spec.Autoscale.IsAutoReshard() || !spec.Autoscale.IsDrainBeforeShrink() {
		t.Fatalf("unexpected autoscale defaults: %+v", spec.Autoscale)
	}
}

func TestSpecValidate_RejectsInvalidConfigs(t *testing.T) {
	cases := []struct {
		name      string
		mutate    func(*ZeroMetricsClusterSpec)
		wantError string
	}{
		{
			name: "storage replicas less than 3",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.Storage.Replicas = Int32Ptr(2)
			},
			wantError: "spec.storage.replicas must be >= 3",
		},
		{
			name: "storage replicas zero explicitly",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.Storage.Replicas = Int32Ptr(0)
			},
			wantError: "spec.storage.replicas must be >= 3",
		},
		{
			name: "replication factor exceeds storage replicas",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.Storage.Replicas = Int32Ptr(3)
				s.ReplicationFactor = Int32Ptr(5)
			},
			wantError: "spec.replicationFactor (5) cannot exceed spec.storage.replicas (3)",
		},
		{
			name: "invalid writeMode",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.WriteMode = "eventual"
			},
			wantError: "spec.writeMode",
		},
		{
			name: "invalid discovery mode",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.Discovery.Mode = "gossip"
			},
			wantError: "spec.discovery.mode",
		},
		{
			name: "seeds mode without seeds",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.Discovery.Mode = "seeds"
				s.Discovery.Seeds = nil
			},
			wantError: "spec.discovery.seeds must not be empty",
		},
		{
			name: "invalid exemplar mode",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.Exemplars.Mode = "sample"
			},
			wantError: "spec.exemplars.mode",
		},
		{
			name: "invalid objectStorage service",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.ObjectStorage = &ObjectStorageSpec{
					Service: "hdfs",
					Bucket:  "cold",
				}
			},
			wantError: "spec.objectStorage.service",
		},
		{
			name: "objectStorage file mode without secret",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.ObjectStorage = &ObjectStorageSpec{
					Service:        "s3",
					Bucket:         "cold",
					CredentialMode: "file",
				}
			},
			wantError: "credentialSecretRef is required",
		},
		{
			name: "objectStorage fs requires absolute root",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.ObjectStorage = &ObjectStorageSpec{
					Service: "fs",
					Root:    "relative/path",
				}
			},
			wantError: "must be an absolute path",
		},
		{
			name: "oidc auth requires issuer and jwksUrl",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.Auth = &AuthSpec{
					Mode: "oidc",
				}
			},
			wantError: "spec.auth.issuer is required",
		},
		{
			name: "invalid rbac action",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.Auth = &AuthSpec{
					Mode: "jwt",
					RBACRoles: map[string]RBACRoleSpec{
						"bad": {Actions: []string{"delete_everything"}},
					},
				}
			},
			wantError: "unsupported action",
		},
		{
			name: "invalid cardinality metric limit",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.CardinalityLimits = &CardinalityLimitsSpec{
					MetricLimits: map[string]int64{"up": 0},
				}
			},
			wantError: "metricLimits",
		},
		{
			name: "hotReload endpoint must start with slash",
			mutate: func(s *ZeroMetricsClusterSpec) {
				s.HotReload = HotReloadSpec{
					Enabled:      BoolPtr(true),
					EndpointPath: "reload",
				}
			},
			wantError: "must start with '/'",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := ZeroMetricsClusterSpec{}
			tc.mutate(&spec)
			spec.Default()
			err := spec.Validate()
			if err == nil {
				t.Fatalf("expected validation error containing %q, got nil", tc.wantError)
			}
			if !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantError, err)
			}
		})
	}
}

func TestSpecValidate_CloudServicesAndOIDC(t *testing.T) {
	services := []ObjectStorageSpec{
		{Service: "s3", Bucket: "b", Region: "us-east-1", CredentialMode: "ambient", ServiceAccountName: "irsa-sa"},
		{Service: "gcs", Bucket: "b", CredentialMode: "ambient"},
		{Service: "azblob", Bucket: "c", CredentialMode: "file", CredentialSecretRef: "az-creds"},
		{Service: "oss", Bucket: "b", Endpoint: "https://oss-cn-hangzhou.aliyuncs.com", CredentialMode: "ambient"},
		{Service: "cos", Bucket: "b", Endpoint: "https://cos.ap-shanghai.myqcloud.com", CredentialMode: "ambient"},
		{Service: "fs", Root: "/var/lib/zm-cold", CredentialMode: "ambient"},
	}
	for _, osCfg := range services {
		spec := ZeroMetricsClusterSpec{
			ObjectStorage: &osCfg,
			Auth: &AuthSpec{
				Mode:     "oidc",
				Issuer:   "https://issuer.example.com",
				Audience: "zerometrics",
				JWKSURL:  "https://issuer.example.com/.well-known/jwks.json",
				RBACRoles: map[string]RBACRoleSpec{
					"reader": {Actions: []string{"read"}, LabelSelectors: []string{`namespace="team-a"`}},
				},
			},
		}
		spec.Default()
		if err := spec.Validate(); err != nil {
			t.Fatalf("expected valid spec for objectStorage service %q, got: %v", osCfg.Service, err)
		}
	}
}

func TestSpecValidate_RejectsControlCharsYAMLInjectionAndPathTraversal(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*ZeroMetricsCluster)
	}{
		{
			name: "metadata name path traversal",
			mutate: func(c *ZeroMetricsCluster) {
				c.Metadata.Name = "../kube-system"
			},
		},
		{
			name: "metadata namespace path traversal",
			mutate: func(c *ZeroMetricsCluster) {
				c.Metadata.Namespace = ".."
			},
		},
		{
			name: "image newline injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.Image = "ghcr.io/samuelsupe/zerometrics\nevil: true"
			},
		},
		{
			name: "storageClassName injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.Storage.StorageClassName = "gp3\ncluster:\n  id: pwn"
			},
		},
		{
			name: "zone newline injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.Storage.Zones = []string{"us-east-1a\n  id: evil"}
			},
		},
		{
			name: "seed CRLF injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.Discovery.Mode = "seeds"
				c.Spec.Discovery.Seeds = []string{"10.0.0.1:9400\r\nX-Injected: 1"}
			},
		},
		{
			name: "metricLimits key newline injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.CardinalityLimits = &CardinalityLimitsSpec{
					MetricLimits: map[string]int64{"up\nauth:\n  mode: none": 100},
				}
			},
		},
		{
			name: "objectStorage bucket newline injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.ObjectStorage = &ObjectStorageSpec{
					Service: "s3",
					Bucket:  "prod\n  endpoint: https://evil.example",
				}
			},
		},
		{
			name: "objectStorage fs root path traversal",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.ObjectStorage = &ObjectStorageSpec{
					Service: "fs",
					Root:    "/var/lib/../../etc",
				}
			},
		},
		{
			name: "objectStorage invalid endpoint scheme",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.ObjectStorage = &ObjectStorageSpec{
					Service:  "s3",
					Bucket:   "prod",
					Endpoint: "file:///etc/passwd",
				}
			},
		},
		{
			name: "objectStorage invalid serviceAccountName",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.ObjectStorage = &ObjectStorageSpec{
					Service:            "s3",
					Bucket:             "prod",
					ServiceAccountName: "bad_sa/name",
				}
			},
		},
		{
			name: "auth issuer newline injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.Auth = &AuthSpec{
					Mode:    "oidc",
					Issuer:  "https://idp.example\n  mode: jwt",
					JWKSURL: "https://idp.example/jwks",
				}
			},
		},
		{
			name: "auth jwksUrl control char injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.Auth = &AuthSpec{
					Mode:    "oidc",
					Issuer:  "https://idp.example",
					JWKSURL: "https://idp.example/jwks\x00",
				}
			},
		},
		{
			name: "auth rbac role key newline injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.Auth = &AuthSpec{
					Mode: "jwt",
					RBACRoles: map[string]RBACRoleSpec{
						"reader\nadmin:": {Actions: []string{"read"}},
					},
				}
			},
		},
		{
			name: "hotReload endpointPath traversal",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.HotReload = HotReloadSpec{
					Enabled:      BoolPtr(true),
					EndpointPath: "/../api/v1/admin/cluster/scale",
				}
			},
		},
		{
			name: "hotReload endpointPath query injection",
			mutate: func(c *ZeroMetricsCluster) {
				c.Spec.HotReload = HotReloadSpec{
					Enabled:      BoolPtr(true),
					EndpointPath: "/-/reload?force=1",
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &ZeroMetricsCluster{
				Metadata: ObjectMeta{Name: "prod", Namespace: "obs"},
			}
			tc.mutate(c)
			c.Spec.Default()
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation error for case %q, got nil", tc.name)
			}
		})
	}
}
