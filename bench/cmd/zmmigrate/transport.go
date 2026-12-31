package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"
)

var tooLarge = errors.New("export window too large")

func (j *job) post(body []byte, read bool, floats, hist int) ([]byte, error) {
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			time.Sleep((100 * time.Millisecond) << min(6, attempt-1))
		}
		req, err := http.NewRequest("POST", j.remote.URL, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		if j.token != "" {
			raw, err := os.ReadFile(j.token)
			if err != nil {
				return nil, err
			}
			token := strings.TrimSpace(string(raw))
			if token == "" {
				return nil, errors.New("empty token file")
			}
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if j.remote.Tenant != "" {
			req.Header.Set("X-Scope-OrgID", j.remote.Tenant)
		}
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("User-Agent", "ZeroMetrics-zmmigrate/0.4")
		limit := int64(4096)
		if read {
			req.Header.Set("Content-Type", "application/x-protobuf")
			req.Header.Set("Accept-Encoding", "snappy")
			req.Header.Set("X-Prometheus-Remote-Read-Version", "0.1.0")
			limit = int64(snappy.MaxEncodedLen(j.maxBytes))
		} else {
			req.Header.Set("Content-Type", "application/x-protobuf;proto=io.prometheus.write.v2.Request")
			req.Header.Set("X-Prometheus-Remote-Write-Version", "2.0.0")
		}
		res, err := j.client.Do(req)
		if err != nil {
			if attempt < j.retries {
				continue
			}
			return nil, err
		}
		data, e := io.ReadAll(io.LimitReader(res.Body, limit+1))
		res.Body.Close()
		if e != nil || res.StatusCode >= 500 || res.StatusCode == 429 {
			if attempt < j.retries {
				continue
			}
			if e != nil {
				return nil, e
			}
		}
		if read && res.StatusCode == 413 {
			return nil, tooLarge
		}
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return nil, fmt.Errorf("upstream %s: %.300s", res.Status, data)
		}
		if read {
			if res.StatusCode != 200 || !strings.EqualFold(res.Header.Get("Content-Encoding"), "snappy") {
				return nil, errors.New("expected complete snappy Remote Read response")
			}
			if int64(len(data)) > limit {
				return nil, tooLarge
			}
			return data, nil
		}
		if v := res.Header.Get("X-ZeroMetrics-HA-Dropped"); v != "" && v != "0" {
			return nil, errors.New("destination HA policy dropped points")
		}
		for _, p := range []struct {
			kind string
			want int
		}{{"Samples", floats}, {"Histograms", hist}} {
			name := "X-Prometheus-Remote-Write-" + p.kind + "-Written"
			actual, e := strconv.Atoi(res.Header.Get(name))
			if e != nil || actual != p.want {
				return nil, fmt.Errorf("%s=%q, expected %d", name, res.Header.Get(name), p.want)
			}
		}
		return nil, nil
	}
}

func (j *job) fetch(filters []*prompb.LabelMatcher, start, end int64) ([]byte, error) {
	r := prompb.ReadRequest{Queries: []*prompb.Query{{StartTimestampMs: start, EndTimestampMs: end, Matchers: filters}}}
	body, err := r.Marshal()
	if err != nil {
		return nil, err
	}
	return j.post(snappy.Encode(nil, body), true, 0, 0)
}

func (j *job) decode(data []byte, start, end int64) ([]*prompb.TimeSeries, int64, error) {
	size, err := snappy.DecodedLen(data)
	if err != nil {
		return nil, 0, err
	}
	if size > j.maxBytes {
		return nil, 0, tooLarge
	}
	raw, err := snappy.Decode(nil, data)
	if err != nil {
		return nil, 0, err
	}
	var r prompb.ReadResponse
	if err = r.Unmarshal(raw); err != nil {
		return nil, 0, err
	}
	if len(r.Results) != 1 || r.Results[0] == nil {
		return nil, 0, errors.New("expected one complete query result")
	}
	var n int64
	for _, row := range r.Results[0].Timeseries {
		if row == nil || len(row.Labels) == 0 || len(row.Exemplars) != 0 {
			return nil, 0, errors.New("invalid or unsupported series")
		}
		for i, l := range row.Labels {
			if l.Name == "" || (i != 0 && row.Labels[i-1].Name >= l.Name) {
				return nil, 0, errors.New("invalid label ordering")
			}
		}
		for i, s := range row.Samples {
			if s.Timestamp < start || s.Timestamp > end || (i > 0 && row.Samples[i-1].Timestamp >= s.Timestamp) {
				return nil, 0, errors.New("invalid sample interval")
			}
		}
		f := 0
		for i, h := range row.Histograms {
			for f < len(row.Samples) && row.Samples[f].Timestamp < h.Timestamp {
				f++
			}
			if h.Timestamp < start || h.Timestamp > end || (i > 0 && row.Histograms[i-1].Timestamp >= h.Timestamp) || (f < len(row.Samples) && row.Samples[f].Timestamp == h.Timestamp) {
				return nil, 0, errors.New("invalid histogram interval")
			}
		}
		n += int64(len(row.Samples) + len(row.Histograms))
	}
	return r.Results[0].Timeseries, n, nil
}

// Remote Read sample and histogram fields are wire-compatible with v2.
// Only emit labels and sample fields; an empty Metadata would overwrite
// existing HELP, TYPE and UNIT values on import.
func field(buf []byte, n protowire.Number, b []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(buf, n, protowire.BytesType), b)
}

type batch struct {
	symbols, rows []byte
	index         map[string]uint64
	floats, hist  int
}

func (b *batch) labels(labels []prompb.Label) []byte {
	if b.index == nil {
		b.index = map[string]uint64{"": 0}
		b.symbols = field(nil, 4, nil)
	}
	var refs []byte
	for _, l := range labels {
		for _, s := range []string{l.Name, l.Value} {
			i, ok := b.index[s]
			if !ok {
				i = uint64(len(b.index))
				b.index[s] = i
				b.symbols = field(b.symbols, 4, []byte(s))
			}
			refs = protowire.AppendVarint(refs, i)
		}
	}
	return field(nil, 1, refs)
}

func (j *job) send(rows []*prompb.TimeSeries) error {
	var b batch
	flush := func() error {
		if len(b.rows) == 0 {
			return nil
		}
		start := time.Now()
		data := snappy.Encode(nil, append(b.symbols, b.rows...))
		_, err := j.post(data, false, b.floats, b.hist)
		if err != nil {
			return err
		}
		if j.samplesPerSec > 0 {
			time.Sleep(time.Duration(b.floats+b.hist)*time.Second/time.Duration(j.samplesPerSec) - time.Since(start))
		}
		b = batch{}
		return nil
	}
	for _, r := range rows {
		// Merge runs of mixed float/native-histogram samples by timestamp,
		// while keeping each v2 series homogeneous.
		f, h := 0, 0
		for f < len(r.Samples) || h < len(r.Histograms) {
			isFloat := func() bool {
				return f < len(r.Samples) && (h >= len(r.Histograms) || r.Samples[f].Timestamp < r.Histograms[h].Timestamp)
			}
			floats := isFloat()
			oldSymbols := len(b.symbols)
			msg := b.labels(r.Labels)
			offset := len(msg)
			full := false
			for (f < len(r.Samples) || h < len(r.Histograms)) && isFloat() == floats {
				var raw []byte
				var err error
				var tag protowire.Number
				if floats {
					raw, err = r.Samples[f].Marshal()
					tag = 2
				} else {
					raw, err = r.Histograms[h].Marshal()
					tag = 3
				}
				if err != nil {
					return err
				}
				prev := len(msg)
				msg = field(msg, tag, raw)
				if len(b.symbols)+len(b.rows)+1+protowire.SizeBytes(len(msg)) > j.batchBytes {
					msg = msg[:prev]
					full = true
					break
				}
				if floats {
					f++
					b.floats++
				} else {
					h++
					b.hist++
				}
				if b.floats+b.hist >= j.batchPoints {
					full = true
					break
				}
			}
			if len(msg) > offset {
				b.rows = field(b.rows, 5, msg)
			} else {
				b.symbols = b.symbols[:oldSymbols]
			}
			if full {
				if len(b.rows) == 0 {
					return errors.New("one sample and labels exceed -batch-bytes")
				}
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}
