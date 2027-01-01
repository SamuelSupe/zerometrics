package k8s

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/samuelsupe/zerometrics/deploy/operator/internal/api"
)

const (
	inClusterTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	defaultUserAgent   = "zm-operator/0.7.0"
	defaultHTTPTimeout = 30 * time.Second
	tokenRefreshPeriod = 60 * time.Second
)

// Config configures a pure-stdlib Kubernetes API client.
type Config struct {
	BaseURL            string
	BearerToken        string
	TokenFile          string
	CAFile             string
	CAData             []byte
	ClientCertFile     string
	ClientKeyFile      string
	ClientCertData     []byte
	ClientKeyData      []byte
	InsecureSkipVerify bool
	Timeout            time.Duration
	UserAgent          string
}

// APIError represents an HTTP error returned by the Kubernetes API server.
type APIError struct {
	StatusCode int
	Method     string
	Path       string
	Reason     string
	Message    string
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("k8s API %s %s failed (%d %s): %s", e.Method, e.Path, e.StatusCode, e.Reason, e.Message)
	}
	return fmt.Sprintf("k8s API %s %s failed with HTTP %d", e.Method, e.Path, e.StatusCode)
}

// IsNotFound reports whether err is a Kubernetes 404 NotFound API error.
func IsNotFound(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound
}

// IsConflict reports whether err is a Kubernetes 409 Conflict API error.
func IsConflict(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict
}

// Client is a pure Go stdlib Kubernetes REST and Watch client.
type Client struct {
	baseURL     string
	userAgent   string
	restClient  *http.Client
	watchClient *http.Client

	tokenMu        sync.RWMutex
	bearerToken    string
	tokenFile      string
	tokenRefreshed time.Time
}

// NewClient constructs a Kubernetes REST/Watch client from Config.
func NewClient(cfg Config) (*Client, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("k8s client requires non-empty BaseURL")
	}
	if _, err := url.Parse(baseURL); err != nil {
		return nil, fmt.Errorf("invalid k8s BaseURL %q: %w", baseURL, err)
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}

	caData := cfg.CAData
	if len(caData) == 0 && cfg.CAFile != "" {
		var err error
		caData, err = os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read k8s CA file %q: %w", cfg.CAFile, err)
		}
	}
	if len(caData) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caData) {
			return nil, fmt.Errorf("failed to parse k8s CA PEM data")
		}
		tlsCfg.RootCAs = pool
	}

	certData, keyData := cfg.ClientCertData, cfg.ClientKeyData
	if len(certData) == 0 && cfg.ClientCertFile != "" {
		var err error
		certData, err = os.ReadFile(cfg.ClientCertFile)
		if err != nil {
			return nil, fmt.Errorf("read k8s client cert %q: %w", cfg.ClientCertFile, err)
		}
	}
	if len(keyData) == 0 && cfg.ClientKeyFile != "" {
		var err error
		keyData, err = os.ReadFile(cfg.ClientKeyFile)
		if err != nil {
			return nil, fmt.Errorf("read k8s client key %q: %w", cfg.ClientKeyFile, err)
		}
	}
	if len(certData) > 0 && len(keyData) > 0 {
		pair, err := tls.X509KeyPair(certData, keyData)
		if err != nil {
			return nil, fmt.Errorf("load k8s client TLS keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{pair}
	}

	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       tlsCfg,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}
	ua := cfg.UserAgent
	if ua == "" {
		ua = defaultUserAgent
	}

	c := &Client{
		baseURL:     baseURL,
		userAgent:   ua,
		restClient:  &http.Client{Transport: transport, Timeout: timeout},
		watchClient: &http.Client{Transport: transport, Timeout: 0},
		bearerToken: cfg.BearerToken,
		tokenFile:   cfg.TokenFile,
	}
	if c.tokenFile != "" && c.bearerToken == "" {
		if _, err := c.currentToken(); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// NewInClusterClient builds a client from the Kubernetes Pod in-cluster ServiceAccount files and env vars.
func NewInClusterClient() (*Client, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, fmt.Errorf("in-cluster config unavailable: KUBERNETES_SERVICE_HOST/PORT not set")
	}
	return NewClient(Config{
		BaseURL:   "https://" + net.JoinHostPort(host, port),
		TokenFile: inClusterTokenPath,
		CAFile:    inClusterCAPath,
	})
}

// NewClientFromEnv resolves Kubernetes API credentials in priority order:
// 1. K8S_API_URL override (for local dev, tests, or kubectl proxy)
// 2. KUBECONFIG file (pure-stdlib YAML/JSON parser)
// 3. In-cluster ServiceAccount token + CA bundle
func NewClientFromEnv() (*Client, error) {
	if apiURL := strings.TrimSpace(os.Getenv("K8S_API_URL")); apiURL != "" {
		return NewClient(Config{
			BaseURL:            apiURL,
			BearerToken:        strings.TrimSpace(os.Getenv("K8S_BEARER_TOKEN")),
			CAFile:             strings.TrimSpace(os.Getenv("K8S_CA_FILE")),
			InsecureSkipVerify: strings.EqualFold(os.Getenv("K8S_INSECURE_SKIP_TLS"), "true"),
		})
	}
	if kc := strings.TrimSpace(os.Getenv("KUBECONFIG")); kc != "" {
		first := filepath.SplitList(kc)[0]
		cfg, err := LoadKubeconfig(first)
		if err != nil {
			return nil, err
		}
		return NewClient(cfg)
	}
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		return NewInClusterClient()
	}
	if home, err := os.UserHomeDir(); err == nil {
		defaultKC := filepath.Join(home, ".kube", "config")
		if _, err := os.Stat(defaultKC); err == nil {
			cfg, err := LoadKubeconfig(defaultKC)
			if err != nil {
				return nil, err
			}
			return NewClient(cfg)
		}
	}
	return NewInClusterClient()
}

// LoadKubeconfig parses a standard kubeconfig file (JSON or YAML) using only the Go stdlib.
func LoadKubeconfig(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read kubeconfig %q: %w", path, err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		return parseKubeconfigJSON(trimmed, filepath.Dir(path))
	}
	return parseKubeconfigYAML(raw, filepath.Dir(path))
}

type kubeconfigDoc struct {
	CurrentContext string `json:"current-context"`
	Clusters       []struct {
		Name    string `json:"name"`
		Cluster struct {
			Server                   string `json:"server"`
			CertificateAuthority     string `json:"certificate-authority"`
			CertificateAuthorityData string `json:"certificate-authority-data"`
			InsecureSkipTLSVerify    bool   `json:"insecure-skip-tls-verify"`
		} `json:"cluster"`
	} `json:"clusters"`
	Contexts []struct {
		Name    string `json:"name"`
		Context struct {
			Cluster string `json:"cluster"`
			User    string `json:"user"`
		} `json:"context"`
	} `json:"contexts"`
	Users []struct {
		Name string `json:"name"`
		User struct {
			Token                 string `json:"token"`
			ClientCertificate     string `json:"client-certificate"`
			ClientCertificateData string `json:"client-certificate-data"`
			ClientKey             string `json:"client-key"`
			ClientKeyData         string `json:"client-key-data"`
		} `json:"user"`
	} `json:"users"`
}

func parseKubeconfigJSON(raw []byte, baseDir string) (Config, error) {
	var doc kubeconfigDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return Config{}, fmt.Errorf("decode JSON kubeconfig: %w", err)
	}
	return buildConfigFromDoc(doc, baseDir)
}

func parseKubeconfigYAML(raw []byte, baseDir string) (Config, error) {
	var doc kubeconfigDoc
	section := ""
	idx := -1
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if indent == 0 {
			k, v, ok := splitYAMLKV(trimmed)
			if !ok {
				continue
			}
			switch k {
			case "current-context":
				doc.CurrentContext = unquoteYAML(v)
				section = ""
			case "clusters", "contexts", "users":
				section = k
				idx = -1
			default:
				section = ""
			}
			continue
		}
		isItem := strings.HasPrefix(trimmed, "- ")
		if isItem {
			trimmed = strings.TrimSpace(strings.TrimPrefix(trimmed, "- "))
			switch section {
			case "clusters":
				doc.Clusters = append(doc.Clusters, struct {
					Name    string `json:"name"`
					Cluster struct {
						Server                   string `json:"server"`
						CertificateAuthority     string `json:"certificate-authority"`
						CertificateAuthorityData string `json:"certificate-authority-data"`
						InsecureSkipTLSVerify    bool   `json:"insecure-skip-tls-verify"`
					} `json:"cluster"`
				}{})
				idx = len(doc.Clusters) - 1
			case "contexts":
				doc.Contexts = append(doc.Contexts, struct {
					Name    string `json:"name"`
					Context struct {
						Cluster string `json:"cluster"`
						User    string `json:"user"`
					} `json:"context"`
				}{})
				idx = len(doc.Contexts) - 1
			case "users":
				doc.Users = append(doc.Users, struct {
					Name string `json:"name"`
					User struct {
						Token                 string `json:"token"`
						ClientCertificate     string `json:"client-certificate"`
						ClientCertificateData string `json:"client-certificate-data"`
						ClientKey             string `json:"client-key"`
						ClientKeyData         string `json:"client-key-data"`
					} `json:"user"`
				}{})
				idx = len(doc.Users) - 1
			}
		}
		if idx < 0 {
			continue
		}
		k, v, ok := splitYAMLKV(trimmed)
		if !ok {
			continue
		}
		val := unquoteYAML(v)
		switch section {
		case "clusters":
			switch k {
			case "name":
				doc.Clusters[idx].Name = val
			case "server":
				doc.Clusters[idx].Cluster.Server = val
			case "certificate-authority":
				doc.Clusters[idx].Cluster.CertificateAuthority = val
			case "certificate-authority-data":
				doc.Clusters[idx].Cluster.CertificateAuthorityData = val
			case "insecure-skip-tls-verify":
				doc.Clusters[idx].Cluster.InsecureSkipTLSVerify = strings.EqualFold(val, "true")
			}
		case "contexts":
			switch k {
			case "name":
				doc.Contexts[idx].Name = val
			case "cluster":
				doc.Contexts[idx].Context.Cluster = val
			case "user":
				doc.Contexts[idx].Context.User = val
			}
		case "users":
			switch k {
			case "name":
				doc.Users[idx].Name = val
			case "token":
				doc.Users[idx].User.Token = val
			case "client-certificate":
				doc.Users[idx].User.ClientCertificate = val
			case "client-certificate-data":
				doc.Users[idx].User.ClientCertificateData = val
			case "client-key":
				doc.Users[idx].User.ClientKey = val
			case "client-key-data":
				doc.Users[idx].User.ClientKeyData = val
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return Config{}, fmt.Errorf("scan kubeconfig YAML: %w", err)
	}
	return buildConfigFromDoc(doc, baseDir)
}

func buildConfigFromDoc(doc kubeconfigDoc, baseDir string) (Config, error) {
	ctxName := doc.CurrentContext
	if ctxName == "" && len(doc.Contexts) > 0 {
		ctxName = doc.Contexts[0].Name
	}
	var clusterName, userName string
	for _, c := range doc.Contexts {
		if c.Name == ctxName {
			clusterName = c.Context.Cluster
			userName = c.Context.User
			break
		}
	}
	var cfg Config
	for _, c := range doc.Clusters {
		if c.Name == clusterName || (clusterName == "" && len(doc.Clusters) == 1) {
			cfg.BaseURL = c.Cluster.Server
			cfg.InsecureSkipVerify = c.Cluster.InsecureSkipTLSVerify
			if c.Cluster.CertificateAuthorityData != "" {
				b, err := base64.StdEncoding.DecodeString(c.Cluster.CertificateAuthorityData)
				if err != nil {
					return Config{}, fmt.Errorf("decode kubeconfig certificate-authority-data: %w", err)
				}
				cfg.CAData = b
			} else if c.Cluster.CertificateAuthority != "" {
				cfg.CAFile = resolveRelativePath(baseDir, c.Cluster.CertificateAuthority)
			}
			break
		}
	}
	for _, u := range doc.Users {
		if u.Name == userName {
			cfg.BearerToken = u.User.Token
			if u.User.ClientCertificateData != "" {
				b, err := base64.StdEncoding.DecodeString(u.User.ClientCertificateData)
				if err != nil {
					return Config{}, fmt.Errorf("decode kubeconfig client-certificate-data: %w", err)
				}
				cfg.ClientCertData = b
			} else if u.User.ClientCertificate != "" {
				cfg.ClientCertFile = resolveRelativePath(baseDir, u.User.ClientCertificate)
			}
			if u.User.ClientKeyData != "" {
				b, err := base64.StdEncoding.DecodeString(u.User.ClientKeyData)
				if err != nil {
					return Config{}, fmt.Errorf("decode kubeconfig client-key-data: %w", err)
				}
				cfg.ClientKeyData = b
			} else if u.User.ClientKey != "" {
				cfg.ClientKeyFile = resolveRelativePath(baseDir, u.User.ClientKey)
			}
			break
		}
	}
	if cfg.BaseURL == "" {
		return Config{}, fmt.Errorf("kubeconfig missing cluster server for context %q", ctxName)
	}
	return cfg, nil
}

func resolveRelativePath(baseDir, p string) string {
	if filepath.IsAbs(p) || baseDir == "" {
		return p
	}
	return filepath.Join(baseDir, p)
}

func splitYAMLKV(line string) (string, string, bool) {
	idx := strings.IndexByte(line, ':')
	if idx <= 0 {
		return "", "", false
	}
	return strings.TrimSpace(line[:idx]), strings.TrimSpace(line[idx+1:]), true
}

func unquoteYAML(v string) string {
	v = strings.TrimSpace(v)
	if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
		return v[1 : len(v)-1]
	}
	return v
}

func (c *Client) currentToken() (string, error) {
	c.tokenMu.RLock()
	tok := c.bearerToken
	file := c.tokenFile
	refreshed := c.tokenRefreshed
	c.tokenMu.RUnlock()

	if file == "" || (tok != "" && time.Since(refreshed) < tokenRefreshPeriod) {
		return tok, nil
	}

	b, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("read k8s service account token %q: %w", file, err)
	}
	fresh := strings.TrimSpace(string(b))
	c.tokenMu.Lock()
	c.bearerToken = fresh
	c.tokenRefreshed = time.Now()
	c.tokenMu.Unlock()
	return fresh, nil
}

func (c *Client) doJSON(ctx context.Context, method, path, contentType string, body any, out any) error {
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal %s %s body: %w", method, path, err)
		}
		reqBody = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reqBody)
	if err != nil {
		return fmt.Errorf("build request %s %s: %w", method, path, err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if body != nil {
		if contentType == "" {
			contentType = "application/json"
		}
		req.Header.Set("Content-Type", contentType)
	}
	if tok, err := c.currentToken(); err != nil {
		return err
	} else if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := c.restClient.Do(req)
	if err != nil {
		return fmt.Errorf("k8s %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response %s %s: %w", method, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		apiErr := &APIError{
			StatusCode: resp.StatusCode,
			Method:     method,
			Path:       path,
		}
		var st api.K8sStatus
		if json.Unmarshal(respBytes, &st) == nil && (st.Message != "" || st.Reason != "") {
			apiErr.Reason = st.Reason
			apiErr.Message = st.Message
		} else {
			apiErr.Message = strings.TrimSpace(string(respBytes))
		}
		return apiErr
	}
	if out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return fmt.Errorf("decode %s %s response: %w", method, path, err)
		}
	}
	return nil
}

// --- ZeroMetricsCluster CRUD + Watch + Status ---

func zmcCollectionPath(ns string) string {
	if ns == "" {
		return fmt.Sprintf("/apis/%s/%s/%s", api.Group, api.Version, api.Resource)
	}
	return fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s", api.Group, api.Version, url.PathEscape(ns), api.Resource)
}

func zmcItemPath(ns, name string) string {
	return fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s/%s", api.Group, api.Version, url.PathEscape(ns), api.Resource, url.PathEscape(name))
}

func (c *Client) GetZeroMetricsCluster(ctx context.Context, ns, name string) (*api.ZeroMetricsCluster, error) {
	var out api.ZeroMetricsCluster
	if err := c.doJSON(ctx, http.MethodGet, zmcItemPath(ns, name), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) ListZeroMetricsClusters(ctx context.Context, ns string) (*api.ZeroMetricsClusterList, error) {
	var out api.ZeroMetricsClusterList
	if err := c.doJSON(ctx, http.MethodGet, zmcCollectionPath(ns), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) UpdateZeroMetricsClusterStatus(ctx context.Context, cluster *api.ZeroMetricsCluster) (*api.ZeroMetricsCluster, error) {
	var out api.ZeroMetricsCluster
	path := zmcItemPath(cluster.Metadata.Namespace, cluster.Metadata.Name) + "/status"
	if err := c.doJSON(ctx, http.MethodPut, path, "application/json", cluster, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) PatchZeroMetricsClusterStatus(ctx context.Context, ns, name string, status api.ZeroMetricsClusterStatus) (*api.ZeroMetricsCluster, error) {
	var out api.ZeroMetricsCluster
	path := zmcItemPath(ns, name) + "/status"
	payload := map[string]any{"status": status}
	if err := c.doJSON(ctx, http.MethodPatch, path, "application/merge-patch+json", payload, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// WatchZeroMetricsClusters streams WatchEvents from the Kubernetes API until ctx is cancelled or the server closes the stream.
func (c *Client) WatchZeroMetricsClusters(
	ctx context.Context,
	ns, resourceVersion string,
	onEvent func(eventType string, obj *api.ZeroMetricsCluster) error,
) error {
	q := url.Values{}
	q.Set("watch", "true")
	q.Set("allowWatchBookmarks", "true")
	if resourceVersion != "" {
		q.Set("resourceVersion", resourceVersion)
	}
	path := zmcCollectionPath(ns) + "?" + q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return fmt.Errorf("build watch request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if tok, err := c.currentToken(); err != nil {
		return err
	} else if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := c.watchClient.Do(req)
	if err != nil {
		return fmt.Errorf("watch ZeroMetricsClusters: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return &APIError{
			StatusCode: resp.StatusCode,
			Method:     http.MethodGet,
			Path:       path,
			Message:    strings.TrimSpace(string(body)),
		}
	}

	dec := json.NewDecoder(resp.Body)
	for {
		var evt api.WatchEvent
		if err := dec.Decode(&evt); err != nil {
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("decode watch event: %w", err)
		}
		if evt.Type == "BOOKMARK" {
			continue
		}
		if evt.Type == "ERROR" {
			var st api.K8sStatus
			_ = json.Unmarshal(evt.Object, &st)
			return &APIError{
				StatusCode: st.Code,
				Method:     http.MethodGet,
				Path:       path,
				Reason:     st.Reason,
				Message:    st.Message,
			}
		}
		var cluster api.ZeroMetricsCluster
		if err := json.Unmarshal(evt.Object, &cluster); err != nil {
			return fmt.Errorf("decode watch ZeroMetricsCluster: %w", err)
		}
		if err := onEvent(evt.Type, &cluster); err != nil {
			return err
		}
	}
}

// --- StatefulSet ---

func stsCollectionPath(ns string) string {
	return fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets", url.PathEscape(ns))
}

func stsItemPath(ns, name string) string {
	return fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets/%s", url.PathEscape(ns), url.PathEscape(name))
}

func (c *Client) GetStatefulSet(ctx context.Context, ns, name string) (*api.StatefulSet, error) {
	var out api.StatefulSet
	if err := c.doJSON(ctx, http.MethodGet, stsItemPath(ns, name), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CreateStatefulSet(ctx context.Context, sts *api.StatefulSet) (*api.StatefulSet, error) {
	var out api.StatefulSet
	if err := c.doJSON(ctx, http.MethodPost, stsCollectionPath(sts.Metadata.Namespace), "application/json", sts, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) UpdateStatefulSet(ctx context.Context, sts *api.StatefulSet) (*api.StatefulSet, error) {
	var out api.StatefulSet
	if err := c.doJSON(ctx, http.MethodPut, stsItemPath(sts.Metadata.Namespace, sts.Metadata.Name), "application/json", sts, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) PatchStatefulSet(ctx context.Context, ns, name string, patch any) (*api.StatefulSet, error) {
	var out api.StatefulSet
	if err := c.doJSON(ctx, http.MethodPatch, stsItemPath(ns, name), "application/merge-patch+json", patch, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// --- Deployment ---

func deployCollectionPath(ns string) string {
	return fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments", url.PathEscape(ns))
}

func deployItemPath(ns, name string) string {
	return fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s", url.PathEscape(ns), url.PathEscape(name))
}

func (c *Client) GetDeployment(ctx context.Context, ns, name string) (*api.Deployment, error) {
	var out api.Deployment
	if err := c.doJSON(ctx, http.MethodGet, deployItemPath(ns, name), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CreateDeployment(ctx context.Context, dep *api.Deployment) (*api.Deployment, error) {
	var out api.Deployment
	if err := c.doJSON(ctx, http.MethodPost, deployCollectionPath(dep.Metadata.Namespace), "application/json", dep, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) UpdateDeployment(ctx context.Context, dep *api.Deployment) (*api.Deployment, error) {
	var out api.Deployment
	if err := c.doJSON(ctx, http.MethodPut, deployItemPath(dep.Metadata.Namespace, dep.Metadata.Name), "application/json", dep, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) PatchDeployment(ctx context.Context, ns, name string, patch any) (*api.Deployment, error) {
	var out api.Deployment
	if err := c.doJSON(ctx, http.MethodPatch, deployItemPath(ns, name), "application/merge-patch+json", patch, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// --- Service ---

func svcCollectionPath(ns string) string {
	return fmt.Sprintf("/api/v1/namespaces/%s/services", url.PathEscape(ns))
}

func svcItemPath(ns, name string) string {
	return fmt.Sprintf("/api/v1/namespaces/%s/services/%s", url.PathEscape(ns), url.PathEscape(name))
}

func (c *Client) GetService(ctx context.Context, ns, name string) (*api.Service, error) {
	var out api.Service
	if err := c.doJSON(ctx, http.MethodGet, svcItemPath(ns, name), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CreateService(ctx context.Context, svc *api.Service) (*api.Service, error) {
	var out api.Service
	if err := c.doJSON(ctx, http.MethodPost, svcCollectionPath(svc.Metadata.Namespace), "application/json", svc, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) UpdateService(ctx context.Context, svc *api.Service) (*api.Service, error) {
	var out api.Service
	if err := c.doJSON(ctx, http.MethodPut, svcItemPath(svc.Metadata.Namespace, svc.Metadata.Name), "application/json", svc, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// --- ConfigMap ---

func cmCollectionPath(ns string) string {
	return fmt.Sprintf("/api/v1/namespaces/%s/configmaps", url.PathEscape(ns))
}

func cmItemPath(ns, name string) string {
	return fmt.Sprintf("/api/v1/namespaces/%s/configmaps/%s", url.PathEscape(ns), url.PathEscape(name))
}

func (c *Client) GetConfigMap(ctx context.Context, ns, name string) (*api.ConfigMap, error) {
	var out api.ConfigMap
	if err := c.doJSON(ctx, http.MethodGet, cmItemPath(ns, name), "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CreateConfigMap(ctx context.Context, cm *api.ConfigMap) (*api.ConfigMap, error) {
	var out api.ConfigMap
	if err := c.doJSON(ctx, http.MethodPost, cmCollectionPath(cm.Metadata.Namespace), "application/json", cm, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) UpdateConfigMap(ctx context.Context, cm *api.ConfigMap) (*api.ConfigMap, error) {
	var out api.ConfigMap
	if err := c.doJSON(ctx, http.MethodPut, cmItemPath(cm.Metadata.Namespace, cm.Metadata.Name), "application/json", cm, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// --- Pods & Events ---

func (c *Client) ListPods(ctx context.Context, ns, labelSelector string) (*api.PodList, error) {
	path := fmt.Sprintf("/api/v1/namespaces/%s/pods", url.PathEscape(ns))
	if labelSelector != "" {
		q := url.Values{}
		q.Set("labelSelector", labelSelector)
		path += "?" + q.Encode()
	}
	var out api.PodList
	if err := c.doJSON(ctx, http.MethodGet, path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CreateEvent(ctx context.Context, ev *api.Event) (*api.Event, error) {
	path := fmt.Sprintf("/api/v1/namespaces/%s/events", url.PathEscape(ev.Metadata.Namespace))
	var out api.Event
	if err := c.doJSON(ctx, http.MethodPost, path, "application/json", ev, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
