package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"zerometrics.local/bench/internal/tenant"
)

// A common clock keeps the two independent clients in a mixed trial from
// warming up or draining inside the other client's measurement interval.
func trialStart(barrier, name string) time.Time {
	return trialStartWithin(barrier, name, 3*time.Minute)
}

func trialStartWithin(barrier, name string, limit time.Duration) time.Time {
	if barrier == "" {
		return time.Now().Add(350 * time.Millisecond)
	}
	if err := os.WriteFile(barrier+"."+name, []byte("ready"), 0600); err != nil {
		panic(err)
	}
	until := time.Now().Add(limit)
	for time.Now().Before(until) {
		if raw, err := os.ReadFile(barrier); err == nil {
			ms, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
			if err != nil || ms <= time.Now().UnixMilli() {
				panic("invalid or missed start barrier")
			}
			now := time.Now()
			return now.Add(time.UnixMilli(ms).Sub(now))
		}
		time.Sleep(10 * time.Millisecond)
	}
	panic("start barrier timed out")
}

func (c *queryConfig) read(q *queryCase, buf *bytes.Buffer) error {
	r, err := c.client.Get(c.url + q.path)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	buf.Reset()
	if _, err := buf.ReadFrom(io.LimitReader(r.Body, 2<<20)); err != nil {
		return err
	}
	if r.StatusCode != 200 {
		return fmt.Errorf("%s: %.300s", r.Status, buf.Bytes())
	}
	return nil
}

func (c *queryConfig) warm(cases []*queryCase) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < c.workers; i++ {
		wg.Go(func() {
			var buf bytes.Buffer
			for {
				i := int(next.Add(1)) - 1
				if i >= len(cases) {
					return
				}
				if err := c.read(cases[i], &buf); err != nil {
					panic(fmt.Errorf("preflight %s: %w", cases[i].path, err))
				}
				if err := cases[i].check(buf.Bytes()); err != nil {
					panic(fmt.Errorf("preflight %s: %w", cases[i].path, err))
				}
			}
		})
	}
	wg.Wait()
}

type querySample struct {
	latency int64
	length  int
	moment  int
	kind    shape
	repeat  bool
	err     error
}

type pendingQuery struct {
	result querySample
	q      *queryCase
	buf    *bytes.Buffer
}

func (c *queryConfig) measure(cases []*queryCase, barrier string) {
	dashboard := c.profile == "dashboard"
	start := trialStart(barrier, "reader")
	end := start.Add(time.Duration(c.seconds) * time.Second)
	var wg sync.WaitGroup
	var next, failures, blocked, waitNS atomic.Int64
	// Observe latency on the last byte. Validate off the HTTP workers,
	// report any backpressure and drain all checks before accepting a run.
	queue := make(chan pendingQuery, 128)
	buffers := sync.Pool{New: func() any { return &bytes.Buffer{} }}
	var validators sync.WaitGroup
	samples := make([][]querySample, 4)
	for w := range samples {
		validators.Go(func() {
			for item := range queue {
				s := item.result
				if s.err == nil {
					s.err = item.q.check(item.buf.Bytes())
				}
				if s.err != nil {
					s.err = fmt.Errorf("%s: %w", item.q.path, s.err)
					failures.Add(1)
				}
				buffers.Put(item.buf)
				samples[w] = append(samples[w], s)
			}
		})
	}
	for range c.workers {
		wg.Go(func() {
			time.Sleep(time.Until(start))
			for failures.Load() < 10 {
				i := int(next.Add(1)) - 1
				due := time.Now()
				if dashboard {
					if i >= len(cases) {
						break
					}
					due = start.Add(time.Duration(i/c.panels) * 10 * time.Second)
					time.Sleep(time.Until(due))
				} else if !due.Before(end) {
					break
				}
				q := cases[i%len(cases)]
				buf := buffers.Get().(*bytes.Buffer)
				err := c.read(q, buf)
				done := time.Now()
				item := pendingQuery{querySample{
					latency: done.Sub(due).Microseconds(), length: buf.Len(),
					moment: int(done.Sub(start) / time.Second), kind: q.kind,
					repeat: dashboard && i/c.panels%3 != 0, err: err,
				}, q, buf}
				select {
				case queue <- item:
				default:
					queue <- item
					blocked.Add(1)
					waitNS.Add(time.Since(done).Nanoseconds())
				}
			}
		})
	}
	wg.Wait()
	close(queue)
	validators.Wait()
	if failures.Load() == 0 {
		time.Sleep(time.Until(end))
	}
	elapsed := time.Since(start).Seconds()
	var total observation
	var fresh, repeated observation
	classes := map[string]*observation{}
	buckets := make([]int, (c.seconds+59)/60)
	trailing := 0
	for _, series := range samples {
		for _, s := range series {
			kind := s.kind.name()
			if classes[kind] == nil {
				classes[kind] = &observation{}
			}
			o := classes[kind]
			o.Latency = append(o.Latency, s.latency)
			if s.err != nil {
				o.Failed++
				if o.FirstError == "" {
					o.FirstError = s.err.Error()
				}
				continue
			}
			o.Sizes += int64(s.length)
			if dashboard {
				if s.repeat {
					repeated.Latency = append(repeated.Latency, s.latency)
				} else {
					fresh.Latency = append(fresh.Latency, s.latency)
				}
			}
			if s.moment >= c.seconds {
				trailing++
			} else {
				buckets[s.moment/60]++
			}
		}
	}
	byKind := make(map[string]any)
	for k, o := range classes {
		total.add(o)
		byKind[k] = o.summary()
	}
	complete := len(total.Latency) - int(total.Failed) - trailing
	var variants int
	schedule := sha256.New()
	unique := make(map[string]struct{})
	for _, q := range cases {
		fmt.Fprintln(schedule, q.path)
		unique[q.path] = struct{}{}
		q.known.Range(func(_, _ any) bool { variants++; return true })
	}
	report := map[string]any{
		"profile": c.profile, "origin_ms": c.origin, "panels": c.panels, "workers": c.workers,
		"schedule_sha256": fmt.Sprintf("%x", schedule.Sum(nil)), "unique_urls": len(unique),
		"duration": c.seconds, "start_ms": start.UnixMilli(), "elapsed": elapsed, "cases": len(cases),
		"validated_encodings": variants, "query": total.summary(), "by_kind": byKind,
		"blocked_checks": blocked.Load(), "check_wait_ms": float64(waitNS.Load()) / 1e6,
		"completed_in_window": complete, "after_end": trailing, "per_minute": buckets,
		"qps": float64(complete) / float64(c.seconds),
	}
	if dashboard {
		report["new_window"] = fresh.summary()
		report["same_window"] = repeated.summary()
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		panic(err)
	}
	if total.Failed != 0 || complete == 0 || dashboard && complete != len(cases) {
		os.Exit(1)
	}
}

func runQueries(args []string) {
	var c queryConfig
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	fs.StringVar(&c.url, "url", "", "database URL")
	fs.StringVar(&c.profile, "profile", "range", "range, high, dashboard or mixed")
	fs.Int64Var(&c.origin, "base-ms", 0, "common dataset origin, in milliseconds")
	fs.IntVar(&c.panels, "panels", 50, "number of dense pools")
	fs.IntVar(&c.series, "series", 10000000, "number of counter series")
	fs.IntVar(&c.workers, "workers", 8, "concurrent requests")
	fs.IntVar(&c.seconds, "seconds", 300, "duration, at most 600s")
	action := fs.String("action", "measure", "seed, audit, check or measure")
	barrier := fs.String("barrier", "", "path to the start barrier")
	if err := fs.Parse(args); err != nil {
		panic(err)
	}
	if c.origin <= 0 || c.origin%30000 != 0 || c.url == "" || c.panels < 1 || c.workers < 1 || c.seconds < 1 || c.seconds > 600 {
		panic("need URL, 30s-aligned base-ms, positive panels/workers and 1..600s")
	}
	c.client = tenant.Client(&http.Client{Transport: &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 512, DisableCompression: true}, Timeout: 30 * time.Second})
	if *action == "seed" {
		c.seed()
		return
	}
	if *action == "audit" {
		c.audit()
		return
	}
	if *action != "check" && *action != "measure" {
		panic("invalid query action")
	}
	cases := c.cases()
	c.expected(cases)
	if c.profile != "dashboard" || *action == "check" {
		c.warm(cases)
		fmt.Fprintf(os.Stderr, "validated %d scheduled requests\n", len(cases))
	}
	if *action == "measure" {
		c.measure(cases, *barrier)
	}
}
