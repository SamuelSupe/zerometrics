// zmmixed generates an open-loop sequence of distinct standard protocol batches.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	v2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	col "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	m "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpcgzip "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/proto"

	"zerometrics.local/bench/internal/tenant"
)

const seed = 720
const batch = 2000
const cadence = 10 * time.Second

var names = []string{"zm_v1_total", "zm_v2_total", "zm_otel_total", "zm_delta_total", "zm_latency"}
var keys = []string{"__name__", "cluster", "instance", "job", "pool", "service", "zone"}
var hostNames, services, zones [1000]string

func init() {
	for i := range 1000 {
		hostNames[i] = "host-" + strconv.Itoa(i)
		services[i] = "svc-" + strconv.Itoa(i%10)
		zones[i] = "zone-" + strconv.Itoa(i/10%4)
	}
}

func delay(pool int) int {
	switch pool % 10 {
	case 0:
		return 718
	case 1:
		return 30
	default:
		return 2
	}
}

type packets struct {
	number     int
	kind       int
	grpc, gzip bool
	label      string
}

func schedule(seq, pools int) packets {
	// Interleave each 100-batch cycle. Every second at full scale contains
	// exactly 400 RW, 50 cumulative, 45 delta and 5 histogram requests.
	frames := pools / 2
	cycle := (seq % frames) / 100
	slot := seq * 37 % 100
	start, width, kind := 0, 40, 0
	switch {
	case slot >= 99:
		start, width, kind = 99, 1, 4
	case slot >= 90:
		start, width, kind = 90, 9, 3
	case slot >= 80:
		start, width, kind = 80, 10, 2
	case slot >= 40:
		start, width, kind = 40, 40, 1
	}
	frame := start*(frames/100) + cycle*width + slot - start
	p := packets{number: frame, kind: kind, label: names[kind]}
	if kind > 1 {
		p.grpc = frame%2 == 1
		p.gzip = frame%4 >= 2
		if p.grpc {
			p.label += "/grpc"
		} else {
			p.label += "/http"
		}
		if p.gzip {
			p.label += "/gzip"
		} else {
			p.label += "/plain"
		}
	}
	return p
}

func attr(name, value string) *common.KeyValue {
	return &common.KeyValue{Key: name, Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: value}}}
}

var attrs [1000][6]*common.KeyValue

func init() {
	for i := range 1000 {
		attrs[i] = [6]*common.KeyValue{attr("cluster", "production"), attr("instance", hostNames[i]), attr("job", "api"), nil, attr("service", services[i]), attr("zone", zones[i])}
	}
}

// Skip the current point for one rotating host in each pool. Its slot is
// occupied by the point actually withheld delay(pool) rounds earlier.
func each(p packets, k int, emit func(pool, host, step int)) {
	for pool := p.number * 2; pool < p.number*2+2; pool++ {
		for i := range 1000 {
			if i == k%1000 {
				old := k - delay(pool)
				emit(pool, old%1000, old)
			} else {
				emit(pool, i, k)
			}
		}
	}
}

func stamp(base int64, k int) int64 { return base + int64(k-seed)*10_000 }
func counter(host, k int) float64   { return float64((host+1)*1024 + k + 1) }
func labelValues(p packets, pool string, host int) [7]string {
	return [7]string{names[p.kind], "production", hostNames[host], "api", pool, services[host], zones[host]}
}

// Scratch is owned by a single sender, never shared with the HTTP transport.
// The schedule still includes encoding and compression in request latency.
type encoder struct {
	v1      prompb.WriteRequest
	v2      v2.Request
	symbols v2.SymbolsTable
	raw     []byte
	gzip    *gzip.Writer
}

func (e *encoder) remote(p packets, base int64, k int) ([]byte, error) {
	pools := [2]string{strconv.Itoa(2 * p.number), strconv.Itoa(2*p.number + 1)}
	i := 0
	if p.kind == 0 {
		if e.v1.Timeseries == nil {
			e.v1.Timeseries = make([]prompb.TimeSeries, batch)
			labels := make([]prompb.Label, batch*len(keys))
			samples := make([]prompb.Sample, batch)
			for j := range e.v1.Timeseries {
				ts := &e.v1.Timeseries[j]
				ts.Labels = labels[j*len(keys) : (j+1)*len(keys)]
				for n, key := range keys {
					ts.Labels[n].Name = key
				}
				ts.Samples = samples[j : j+1]
			}
		}
		each(p, k, func(pool, host, step int) {
			ts := &e.v1.Timeseries[i]
			for j, v := range labelValues(p, pools[pool%2], host) {
				ts.Labels[j].Value = v
			}
			ts.Samples[0] = prompb.Sample{Value: counter(host, step), Timestamp: stamp(base, step)}
			i++
		})
		size := e.v1.Size()
		if cap(e.raw) < size {
			e.raw = make([]byte, size+4096)
		}
		n, err := e.v1.MarshalToSizedBuffer(e.raw[:size])
		if err != nil {
			return nil, err
		}
		return e.raw[size-n : size], nil
	}
	if e.v2.Timeseries == nil {
		e.symbols = v2.NewSymbolTable()
		e.v2.Timeseries = make([]v2.TimeSeries, batch)
		refs := make([]uint32, batch*len(keys)*2)
		samples := make([]v2.Sample, batch)
		for j := range e.v2.Timeseries {
			ts := &e.v2.Timeseries[j]
			ts.LabelsRefs = refs[j*len(keys)*2 : (j+1)*len(keys)*2]
			ts.Samples = samples[j : j+1]
			ts.Metadata.Type = v2.Metadata_METRIC_TYPE_COUNTER
		}
	}
	e.symbols.Reset()
	each(p, k, func(pool, host, step int) {
		ts := &e.v2.Timeseries[i]
		for j, v := range labelValues(p, pools[pool%2], host) {
			ts.LabelsRefs[2*j] = e.symbols.Symbolize(keys[j])
			ts.LabelsRefs[2*j+1] = e.symbols.Symbolize(v)
		}
		ts.Samples[0] = v2.Sample{Value: counter(host, step), Timestamp: stamp(base, step)}
		i++
	})
	e.v2.Symbols = e.symbols.Symbols()
	data, err := e.v2.OptimizedMarshal(e.raw)
	e.raw = data
	return data, err
}

func otlp(p packets, base int64, k int) *col.ExportMetricsServiceRequest {
	metric := &m.Metric{Name: names[p.kind]}
	pools := [2]*common.KeyValue{attr("pool", strconv.Itoa(p.number*2)), attr("pool", strconv.Itoa(p.number*2+1))}
	cs := m.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE
	if p.kind == 3 {
		cs = m.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA
	}
	sum := &m.Sum{AggregationTemporality: cs, IsMonotonic: true}
	hist := &m.ExponentialHistogram{AggregationTemporality: cs}
	if p.kind == 4 {
		metric.Data = &m.Metric_ExponentialHistogram{ExponentialHistogram: hist}
		hist.DataPoints = make([]*m.ExponentialHistogramDataPoint, 0, batch)
	} else {
		metric.Data = &m.Metric_Sum{Sum: sum}
		sum.DataPoints = make([]*m.NumberDataPoint, 0, batch)
	}
	start := uint64(stamp(base, -1)) * 1e6
	each(p, k, func(pool, host, step int) {
		values := attrs[host]
		values[3] = pools[pool%2]
		end := uint64(stamp(base, step)) * 1e6
		if p.kind == 4 {
			counts := make([]uint64, 16)
			for i := range counts {
				counts[i] = uint64(step + 1)
			}
			total := float64(80 * (step + 1))
			hist.DataPoints = append(hist.DataPoints, &m.ExponentialHistogramDataPoint{
				Attributes: values[:], StartTimeUnixNano: start, TimeUnixNano: end, Scale: 2, Count: uint64(16 * (step + 1)), Sum: &total,
				Positive: &m.ExponentialHistogramDataPoint_Buckets{BucketCounts: counts},
			})
		} else {
			first := start
			v := int64(counter(host, step))
			if p.kind == 3 {
				v = int64(host%5 + 1)
				first = end - 10_000_000_000
			}
			sum.DataPoints = append(sum.DataPoints, &m.NumberDataPoint{
				Attributes: values[:], StartTimeUnixNano: first, TimeUnixNano: end, Value: &m.NumberDataPoint_AsInt{AsInt: v},
			})
		}
	})
	return &col.ExportMetricsServiceRequest{ResourceMetrics: []*m.ResourceMetrics{{ScopeMetrics: []*m.ScopeMetrics{{Metrics: []*m.Metric{metric}}}}}}
}

type sizes struct{ raw, wire int }
type ctxKey struct{}
type wireStats struct{}

func (wireStats) TagRPC(c context.Context, _ *stats.RPCTagInfo) context.Context { return c }
func (wireStats) HandleRPC(c context.Context, s stats.RPCStats) {
	if o, ok := s.(*stats.OutPayload); ok {
		if v, ok := c.Value(ctxKey{}).(*sizes); ok {
			v.raw = o.Length
			v.wire = o.WireLength
		}
	}
}
func (wireStats) TagConn(c context.Context, _ *stats.ConnTagInfo) context.Context { return c }
func (wireStats) HandleConn(context.Context, stats.ConnStats)                     {}

type sender struct {
	url  string
	http *http.Client
	grpc col.MetricsServiceClient
}

func clients(url, address string) (*sender, func() error, error) {
	if err := grpcgzip.SetLevel(gzip.BestSpeed); err != nil {
		return nil, nil, err
	}
	client, err := grpc.NewClient(address, grpc.WithUnaryInterceptor(tenant.Interceptor(address)), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(wireStats{}))
	if err != nil {
		return nil, nil, err
	}
	h := tenant.Client(&http.Client{Transport: &http.Transport{MaxIdleConns: 256, MaxIdleConnsPerHost: 256, DisableCompression: true}, Timeout: 30 * time.Second})
	return &sender{url, h, col.NewMetricsServiceClient(client)}, client.Close, nil
}

func (s *sender) post(encbuf *encoder, p packets, base int64, k int) (sizes, error) {
	var data []byte
	var err error
	var n sizes
	path, media, enc := "/api/v1/write", "application/x-protobuf", "snappy"
	if p.kind < 2 {
		data, err = encbuf.remote(p, base, k)
		if err != nil {
			return n, err
		}
		if p.kind == 1 {
			media += ";proto=io.prometheus.write.v2.Request;mode=none"
		}
		n.raw = len(data)
		data = snappy.Encode(nil, data)
	} else {
		req := otlp(p, base, k)
		if p.grpc {
			ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), ctxKey{}, &n), 30*time.Second)
			defer cancel()
			var opts []grpc.CallOption
			if p.gzip {
				opts = append(opts, grpc.UseCompressor("gzip"))
			}
			reply, e := s.grpc.Export(ctx, req, opts...)
			if e != nil {
				return n, e
			}
			if reply.PartialSuccess != nil {
				return n, fmt.Errorf("%v", reply.PartialSuccess)
			}
			return n, nil
		}
		path, media, enc = "/v1/metrics", "application/x-protobuf", ""
		data, err = proto.Marshal(req)
		if err != nil {
			return n, err
		}
		n.raw = len(data)
		if p.gzip {
			var b bytes.Buffer
			if encbuf.gzip == nil {
				encbuf.gzip, err = gzip.NewWriterLevel(&b, gzip.BestSpeed)
				if err != nil {
					return n, err
				}
			} else {
				encbuf.gzip.Reset(&b)
			}
			if _, err = encbuf.gzip.Write(data); err != nil {
				return n, err
			}
			if err = encbuf.gzip.Close(); err != nil {
				return n, err
			}
			encbuf.gzip.Reset(io.Discard)
			data = b.Bytes()
			enc = "gzip"
		}
	}
	n.wire = len(data)
	req, err := http.NewRequest(http.MethodPost, s.url+path, bytes.NewReader(data))
	if err != nil {
		return n, err
	}
	req.Header.Set("Content-Type", media)
	if enc != "" {
		req.Header.Set("Content-Encoding", enc)
	}
	if p.kind < 2 {
		version := "0.1.0"
		if p.kind == 1 {
			version = "2.0.0"
		}
		req.Header.Set("X-Prometheus-Remote-Write-Version", version)
	}
	r, err := s.http.Do(req)
	if err != nil {
		return n, err
	}
	defer r.Body.Close()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return n, err
	}
	if r.StatusCode/100 != 2 {
		return n, fmt.Errorf("%s: %.240s", r.Status, body)
	}
	if p.kind == 1 && r.Header.Get("X-Prometheus-Remote-Write-Samples-Written") != strconv.Itoa(batch) {
		return n, fmt.Errorf("v2 written count %q", r.Header.Get("X-Prometheus-Remote-Write-Samples-Written"))
	}
	if p.kind > 1 && len(body) != 0 {
		reply := &col.ExportMetricsServiceResponse{}
		if err := proto.Unmarshal(body, reply); err != nil {
			return n, err
		}
		if reply.PartialSuccess != nil {
			return n, fmt.Errorf("%v", reply.PartialSuccess)
		}
	}
	return n, nil
}
