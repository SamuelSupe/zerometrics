package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Read the common raw range selector from fresh clones, outside timed
// queries. An aggregate or a correct point count alone cannot prove the two
// databases actually contain the same history.
type rawSample struct {
	ms    int64
	value float64
}

func (s *rawSample) UnmarshalJSON(b []byte) error {
	if len(b) < 7 || b[0] != '[' || b[len(b)-1] != ']' {
		return fmt.Errorf("malformed point %s", b)
	}
	t, v, ok := bytes.Cut(b[1:len(b)-1], []byte{','})
	v = bytes.TrimSpace(v)
	if !ok || len(v) < 3 || v[0] != '"' || v[len(v)-1] != '"' {
		return fmt.Errorf("malformed pair %s", b)
	}
	// The writer rounds its sweep to milliseconds. Never round a returned
	// timestamp into a match with a neighbouring sample.
	sec, frac, decimal := bytes.Cut(bytes.TrimSpace(t), []byte{'.'})
	whole, err := strconv.ParseInt(string(sec), 10, 64)
	if err != nil || whole < 0 || whole > (1<<63-1-999)/1000 || (decimal && len(frac) == 0) {
		return fmt.Errorf("invalid fixture timestamp %s", t)
	}
	s.ms = whole * 1000
	scale := int64(100)
	for _, digit := range frac {
		if digit < '0' || digit > '9' || (scale == 0 && digit != '0') {
			return fmt.Errorf("timestamp outside millisecond resolution %s", t)
		}
		s.ms += int64(digit-'0') * scale
		scale /= 10
	}
	s.value, err = strconv.ParseFloat(string(v[1:len(v)-1]), 64)
	return err
}

type rawResult struct {
	Status          string
	IsPartial       bool
	Warnings, Infos []string
	Data            struct {
		ResultType string
		Result     []struct {
			Metric map[string]string
			Values []rawSample
		}
	}
}

func (c *queryConfig) readPool(metric string, pool int, at int64, minutes int, buf *bytes.Buffer) (rawResult, error) {
	selector := fmt.Sprintf("%s{pool=\"%d\"}[%dm]", metric, pool, minutes)
	args := url.Values{"query": {selector}, "time": {strconv.FormatInt(at, 10)}}
	resp, err := c.client.Get(c.url + "/api/v1/query?" + args.Encode())
	if err != nil {
		return rawResult{}, err
	}
	defer resp.Body.Close()
	buf.Reset()
	if _, err := buf.ReadFrom(io.LimitReader(resp.Body, 128<<20)); err != nil {
		return rawResult{}, err
	}
	var doc rawResult
	if err := json.Unmarshal(buf.Bytes(), &doc); err != nil {
		return rawResult{}, err
	}
	if resp.StatusCode != 200 || doc.Status != "success" || doc.IsPartial || len(doc.Warnings)+len(doc.Infos) != 0 ||
		doc.Data.ResultType != "matrix" || len(doc.Data.Result) != panelWidth {
		return rawResult{}, fmt.Errorf("invalid matrix: %.180s", buf.Bytes())
	}
	return doc, nil
}

func poolHost(m map[string]string, metric string, pool int, seen *[panelWidth]bool) (int, error) {
	h, err := strconv.Atoi(strings.TrimPrefix(m["instance"], "host-"))
	if err != nil || h < 0 || h >= panelWidth || seen[h] || len(m) != 7 ||
		m["__name__"] != metric || m["cluster"] != "production" || m["job"] != "api" ||
		m["pool"] != strconv.Itoa(pool) || m["instance"] != "host-"+strconv.Itoa(h) ||
		m["service"] != "svc-"+strconv.Itoa(h%10) || m["zone"] != "zone-"+strconv.Itoa(h/10%4) {
		return 0, fmt.Errorf("invalid labels %v", m)
	}
	seen[h] = true
	return h, nil
}

func (c *queryConfig) auditPool(metric string, pool int, buf *bytes.Buffer) (int, error) {
	doc, err := c.readPool(metric, pool, c.origin/1000-1, 90, buf)
	if err != nil {
		return 0, err
	}
	n := panelHistory
	if metric == panelCounter {
		n = 1
		if pool < c.panels {
			n += panelHistory
		}
	}
	var seen [panelWidth]bool
	for _, r := range doc.Data.Result {
		h, err := poolHost(r.Metric, metric, pool, &seen)
		if err != nil {
			return 0, err
		}
		if len(r.Values) != n {
			return 0, fmt.Errorf("host %d: %d points instead of %d", h, len(r.Values), n)
		}
		id := panelWidth*pool + h
		for i, p := range r.Values {
			ts := c.origin - int64(n-i)*panelStepMS
			var v float64
			if metric == panelGauge {
				v = gauge(id, i, ts)
			} else {
				if i == 0 {
					ts = c.origin - 4800000
				}
				v = counter(id, i, ts, c.origin, true)
			}
			if p.ms != ts || p.value != v {
				return 0, fmt.Errorf("host %d point %d: (%d,%g) instead of (%d,%g)", h, i, p.ms, p.value, ts, v)
			}
		}
	}
	return n * panelWidth, nil
}

func (c *queryConfig) audit() {
	begin := time.Now()
	var next, count atomic.Int64
	var wg sync.WaitGroup
	for range c.workers {
		wg.Go(func() {
			var buf bytes.Buffer
			for {
				j := int(next.Add(1)) - 1
				if j >= c.series/panelWidth+c.panels {
					return
				}
				metric, pool := panelCounter, j
				if j >= c.series/panelWidth {
					metric, pool = panelGauge, j-c.series/panelWidth
				}
				n, err := c.auditPool(metric, pool, &buf)
				if err != nil {
					panic(fmt.Errorf("raw history %s pool=%d: %w", metric, pool, err))
				}
				count.Add(int64(n))
			}
		})
	}
	wg.Wait()
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"origin_ms": c.origin, "series_checked": c.series + c.panels*panelWidth,
		"samples_checked": count.Load(), "elapsed": time.Since(begin).Seconds(),
	}); err != nil {
		panic(err)
	}
}
