// Test overlay for github.com/prometheus/compliance at 1f3b4785fcf6.
package promql_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/api"
	"github.com/prometheus/compliance"
	"github.com/prometheus/compliance/promql"
	"github.com/prometheus/prometheus/prompb"
)

type referenceTarget struct {
	prometheus
	address chan<- string
}

func (p referenceTarget) Run(ctx context.Context, opts promql.Options) error {
	p.address <- opts.QueryHostPort
	return p.prometheus.Run(ctx, opts)
}

// Keep the upstream reference unauthenticated. Only the ephemeral target
// created by Run should receive this test tenant's credentials.
type tenantTransport struct {
	target atomic.Value
	inner  http.RoundTripper
}

func bindTestTenant(req *http.Request) {
	req.Header.Set("X-Scope-OrgID", "101")
	req.Header.Set("Authorization", "Bearer "+os.Getenv("ZM_COMPLIANCE_BEARER"))
}
func (a *tenantTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host == a.target.Load() {
		r = r.Clone(r.Context())
		bindTestTenant(r)
	}
	return a.inner.RoundTrip(r)
}

type zeroTarget struct {
	transport   *tenantTransport
	reference   <-chan string
	earliestEnd int64
}

func (zeroTarget) Name() string { return "zerometrics" }

func post(ctx context.Context, addr, path string, msg interface{ Marshal() ([]byte, error) }) ([]byte, error) {
	raw, err := msg.Marshal()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "http://"+addr+"/api/v1/"+path, bytes.NewReader(snappy.Encode(nil, raw)))
	if err != nil {
		return nil, err
	}
	if path == "write" {
		bindTestTenant(req)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	req.Header.Set("X-Prometheus-Remote-Read-Version", "0.1.0")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if res.StatusCode/100 != 2 {
		return nil, fmt.Errorf("%s: %s %.360s", path, res.Status, data)
	}
	return data, err
}

// The synthetic timestamps predate normal WAL forwarding. Read the stored
// samples from both independent Prometheus scrapers, including histograms.
// Comparing their canonical payloads catches a missed scrape before it can
// look like a difference in PromQL evaluation.
func recorded(ctx context.Context, addr string, read *prompb.ReadRequest) (*prompb.WriteRequest, int64, error) {
	wire, err := post(ctx, addr, "read", read)
	if err != nil {
		return nil, 0, err
	}
	body, err := snappy.Decode(nil, wire)
	if err != nil {
		return nil, 0, err
	}
	var reply prompb.ReadResponse
	if err = reply.Unmarshal(body); err != nil {
		return nil, 0, err
	}
	req := &prompb.WriteRequest{}
	var latest int64
	for _, result := range reply.Results {
		for _, ts := range result.Timeseries {
			for _, label := range ts.Labels {
				if label.Name == "__name__" && label.Value == "demo_num_cpus" && len(ts.Samples) >= 145 {
					latest = ts.Samples[len(ts.Samples)-1].Timestamp
				}
			}
			req.Timeseries = append(req.Timeseries, *ts)
		}
	}
	return req, latest, nil
}

func canonical(req *prompb.WriteRequest) ([]string, error) {
	data := make([]string, len(req.Timeseries))
	for i := range req.Timeseries {
		raw, err := req.Timeseries[i].Marshal()
		if err != nil {
			return nil, err
		}
		data[i] = string(raw)
	}
	slices.Sort(data)
	return data, nil
}

func replay(ctx context.Context, ref, from, to string, earliestEnd int64) error {
	now := time.Now()
	read := &prompb.ReadRequest{Queries: []*prompb.Query{{
		StartTimestampMs: now.Add(-100 * time.Minute).UnixMilli(), EndTimestampMs: now.UnixMilli(),
		Matchers: []*prompb.LabelMatcher{{Name: "__name__", Type: prompb.LabelMatcher_RE, Value: "demo_.*"}},
	}}}
	var last int64
	var quiet int
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
		req, latest, err := recorded(ctx, from, read)
		if err != nil || latest < earliestEnd || latest%60_000 != 0 {
			continue
		}
		want, until, err := recorded(ctx, ref, read)
		if err != nil || until != latest {
			continue
		}
		// Allow the final sample to settle on both sides, including when
		// setup crossed a minute boundary just before RunTests started.
		if latest != last {
			last, quiet = latest, 0
		}
		quiet++
		if quiet < 4 {
			continue
		}
		a, err := canonical(want)
		if err != nil {
			return err
		}
		b, err := canonical(req)
		if err != nil {
			return err
		}
		if !slices.Equal(a, b) {
			return fmt.Errorf("synthetic input mismatch before query comparison: reference=%d series, sender=%d series, through=%d", len(a), len(b), latest)
		}
		fmt.Printf("verified identical scrape inputs: %d series through %d\n", len(a), latest)
		_, err = post(ctx, to, "write", req)
		return err
	}
}

func (z zeroTarget) Run(ctx context.Context, opts promql.Options) error {
	dir, err := os.MkdirTemp("", "zm-compliance-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	addr, err := compliance.AllocateFreeLocalHostPort()
	if err != nil {
		return err
	}
	child, cancel := context.WithCancel(ctx)
	done := make(chan error, 3)
	target := opts.QueryHostPort
	z.transport.target.Store(target)
	opts.QueryHostPort = addr
	writeAddr := target
	args := []string{"--config", os.Getenv("ZM_COMPLIANCE_CONFIG"), "--http-addr", target, "--grpc-addr", "127.0.0.1:0", "--data-dir", filepath.Join(dir, "data")}
	if path := os.Getenv("ZM_COMPLIANCE_DEPLOYMENT"); path != "" {
		writeAddr = os.Getenv("ZM_COMPLIANCE_INSERT")
		args = []string{"--http-addr", target, "--role", "zm-select", "--node-id", "select-0", "--config", path}
		switch os.Getenv("ZM_COMPLIANCE_MODE") {
		case "raw":
			args = append(args, "--no-batch-queries")
		case "rust":
			args = append(args, "--no-zerolang")
		}
	}
	go func() {
		done <- promql.RunCommand(child, ".", nil, os.Getenv("ZEROMETRICS_BINARY"), args...)
	}()
	go func() { done <- prometheus{}.Run(child, opts) }()
	go func() {
		if e := replay(child, <-z.reference, addr, writeAddr, z.earliestEnd); e != nil {
			done <- e
			return
		}
		<-child.Done()
		done <- child.Err()
	}()
	err = <-done
	cancel()
	<-done
	<-done
	return err
}

func TestZeroMetrics(t *testing.T) {
	address := make(chan string, 1)
	ref := referenceTarget{prometheus: prometheus{}, address: address}
	transport := &tenantTransport{inner: api.DefaultRoundTripper}
	api.DefaultRoundTripper = transport
	defer func() { api.DefaultRoundTripper = transport.inner }()
	target := zeroTarget{transport: transport, reference: address, earliestEnd: time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Minute).UnixMilli()}
	// Leave scrape transport headroom on a shared VM. This changes only
	// replay pacing. The upstream sample timestamps and queries are intact.
	promql.RunTests(t, ref, target, promql.ComplianceTests(), promql.WithScrapeInterval(100*time.Millisecond))
}
