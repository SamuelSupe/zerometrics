// zmbench emits standard Snappy Remote Write requests at a fixed offered rate.
// Scheduling is independent of acknowledgements: a late send retains its original deadline.
package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang/snappy"

	"zerometrics.local/bench/internal/tenant"
)

type frame struct {
	data   []byte
	values []int32
}

func str(out []byte, tag byte, s string) []byte {
	out = append(out, tag)
	out = binary.AppendUvarint(out, uint64(len(s)))
	return append(out, s...)
}

func pair(out []byte, k, v string) []byte {
	out = append(out, 10)
	out = binary.AppendUvarint(out, uint64(4+len(k)+len(v)))
	out = str(out, 10, k)
	return str(out, 18, v)
}

// Fixed-window experiments share RAM and the disk with several stores. Keep
// immutable label templates compressed, expanding into worker-local memory.
// The HTTP request still goes through the identical fill and Snappy path.
func (f frame) packed() frame {
	// Encode reserves its uncompressed upper bound. Retain only the small result.
	f.data = bytes.Clone(snappy.Encode(nil, f.data))
	return f
}

func (f frame) unpack(scratch *[]byte) frame {
	raw, err := snappy.Decode((*scratch)[:cap(*scratch)], f.data)
	if err != nil {
		panic(err)
	}
	*scratch = raw
	f.data = raw
	return f
}

func makeFrame(first, n int) frame {
	return frameGeneration(first, n, 0)
}

// Churn replaces complete pools outside the panel set. Their original labels
// stay registered so a receiver cannot hide growth by discarding older series.
func churnBatch(index, batch, panels, every int) bool {
	return every > 0 && index*batch >= panels*1000 && (index+1)%every == 0
}

func frameGeneration(first, n, generation int) frame {
	return frameFor("zm_http_requests_total", first, n, generation)
}

func frameFor(metric string, first, n, generation int) frame {
	return metricFrame(metric, first, n, generation, nil)
}

func metricFrame(metric string, first, n, generation int, history *archiveSeed) frame {
	data := make([]byte, 0, n*160)
	offsets := make([]int32, 0, n)
	var tmp [16]byte
	number := func(i int) string { return string(strconv.AppendInt(tmp[:0], int64(i), 10)) }
	for id := first; id < first+n; id++ {
		pos := len(data)
		data = append(data, 10, 0, 0)
		data = pair(data, "__name__", metric)
		data = pair(data, "cluster", "production")
		if generation > 0 {
			data = pair(data, "generation", number(generation))
		}
		data = pair(data, "instance", "host-"+number(id%1000))
		data = pair(data, "job", "api")
		data = pair(data, "pool", number(id/1000))
		data = pair(data, "service", "svc-"+number(id%10))
		data = pair(data, "zone", "zone-"+number((id/10)%4))
		if history != nil && id < history.Pools*panelWidth {
			for j, end := range history.Ends {
				data = append(data, 18, 16, 9)
				data = binary.LittleEndian.AppendUint64(data, math.Float64bits(history.value(id, j)))
				data = append(data, 16)
				data = binary.AppendUvarint(data, uint64(end-1)*1000)
			}
		}
		data = append(data, 18, 16, 9)
		offsets = append(offsets, int32(len(data)))
		data = append(data, 0, 0, 0, 0, 0, 0, 0, 0, 16, 0, 0, 0, 0, 0, 0)
		if binary.PutUvarint(data[pos+1:pos+3], uint64(len(data)-pos-3)) != 2 {
			panic("bad frame size")
		}
	}
	return frame{data, offsets}
}

// Adjacent pairs in each service share their timestamps and have opposite
// deviations. The sum of their rates is known even when neither stream is
// linear. A deviation below one sampling interval prevents counter resets.
func counter(id, round int, ts, origin int64, varied bool) float64 {
	if origin != 0 {
		t := ts - origin + 5_000_000
		value := int64(id%1000+1)*1_000_000 + t*int64(id%10+1)
		if varied {
			key := uint32(id/20*10 + id%10)
			h := uint32(t) ^ (key * 0x9e3779b9)
			h = (h ^ (h >> 13)) * 0x85ebca6b
			delta := int64((h ^ (h >> 16)) & 255)
			if id%20 >= 10 {
				delta = -delta
			}
			value += delta
		}
		return float64(value)
	}
	return float64((id%1000+1)*1024 + round + 1)
}

func (f frame) fill(first, round int, ts, origin int64, varied bool, dst []byte) []byte {
	var stamp [10]byte
	if binary.PutUvarint(stamp[:], uint64(ts)) != 6 {
		panic("expected a current epoch millisecond timestamp")
	}
	for i, offset := range f.values {
		b := f.data[offset:]
		binary.LittleEndian.PutUint64(b, math.Float64bits(counter(first+i, round, ts, origin, varied)))
		copy(b[9:15], stamp[:6])
	}
	return snappy.Encode(dst, f.data)
}

// Seed one historical instant per sweep. The coordinator seals every
// replica before releasing the next one, keeping old and hot samples out
// of the same immutable part without changing the logical workload.
func (f frame) historical(first, window int, seed *archiveSeed, dst []byte) []byte {
	var stamp [10]byte
	if binary.PutUvarint(stamp[:], uint64(seed.Ends[window]-1)*1000) != 6 {
		panic("invalid history timestamp")
	}
	for i, offset := range f.values {
		b := f.data[offset:]
		binary.LittleEndian.PutUint64(b, math.Float64bits(seed.value(first+i, window)))
		copy(b[9:15], stamp[:6])
	}
	return snappy.Encode(dst, f.data)
}

func prepareHistory(client *http.Client, targets []string, frames []frame, seed *archiveSeed, batch, workers int, barrier string) {
	for window := range seed.Ends {
		var sending sync.WaitGroup
		for w := 0; w < workers; w++ {
			sending.Go(func() {
				var raw, dst []byte
				for j := w; j < len(frames); j += workers {
					f := frames[j].unpack(&raw)
					dst = f.historical(j*batch, window, seed, dst[:cap(dst)])
					if err := send(client, targets[j%len(targets)]+"/api/v1/write", dst); err != nil {
						panic(err)
					}
				}
			})
		}
		sending.Wait()
		path := fmt.Sprintf("%s.history-%d", barrier, window)
		start := trialStartWithin(path, "ready", 10*time.Minute)
		time.Sleep(time.Until(start))
	}
}

// Populate the full lookback of the dashboard panels on both systems before
// timing. Each label set uses the same samples as the regular writer.
func preparePanels(client *http.Client, target string, panels, workers, points, series, rate int, origin int64, varied bool, seedRate int) {
	prepareMetric(client, target, "zm_http_requests_total", panels, workers, points, series, rate, origin, seedRate,
		func(id, k int, ts int64) float64 { return counter(id, k+1, ts, origin, varied) })
}

func prepareMetric(client *http.Client, target, metric string, panels, workers, points, series, rate int, origin int64, seedRate int, sample func(int, int, int64) float64) {
	last := time.Now().Add(-time.Second).UnixMilli()
	width := min(20, max(1, 20000/points))
	// A full dashboard seed can exceed a tenant's entire one-second
	// allowance. A shared ticker drops missed turns instead of letting
	// blocked workers release a catch-up burst. It stops before warmup.
	var turns <-chan time.Time
	if seedRate > 0 {
		ticker := time.NewTicker(time.Second * time.Duration(width*points) / time.Duration(seedRate))
		defer ticker.Stop()
		turns = ticker.C
	}
	var tasks sync.WaitGroup
	for w := 0; w < workers; w++ {
		tasks.Go(func() {
			var raw, encoded []byte
			for first := w * width; first < panels*1000; first += workers * width {
				raw = raw[:0]
				for id := first; id < min(first+width, panels*1000); id++ {
					keyFrame := frameFor(metric, id, 1, 0)
					key := keyFrame.data[3 : int(keyFrame.values[0])-3]
					raw = append(raw, 10)
					raw = binary.AppendUvarint(raw, uint64(len(key)+18*points))
					raw = append(raw, key...)
					for k := 0; k < points; k++ {
						ts := last - int64(points-1-k)*10_000
						if origin != 0 {
							ts = origin - (int64(points-k)*int64(series)*1000+int64(rate)-1)/int64(rate)
						}
						raw = append(raw, 18, 16, 9)
						raw = binary.LittleEndian.AppendUint64(raw, math.Float64bits(sample(id, k, ts)))
						raw = append(raw, 16)
						raw = binary.AppendUvarint(raw, uint64(ts))
					}
				}
				encoded = snappy.Encode(encoded[:cap(encoded)], raw)
				if turns != nil {
					<-turns
				}
				if err := send(client, target+"/api/v1/write", encoded); err != nil {
					panic(err)
				}
			}
		})
	}
	tasks.Wait()
}

type observation struct {
	Latency    []int64
	Queue      []int64
	Sizes      int64
	Failed     int64
	FirstError string
}

func (o *observation) record(sent, scheduled, completed time.Time, size int, err error) {
	o.Latency = append(o.Latency, completed.Sub(scheduled).Microseconds())
	o.Queue = append(o.Queue, sent.Sub(scheduled).Microseconds())
	if err == nil {
		o.Sizes += int64(size)
		return
	}
	if o.FirstError == "" {
		o.FirstError = err.Error()
	}
	o.Failed++
}
func (o *observation) add(b *observation) {
	o.Latency = append(o.Latency, b.Latency...)
	o.Queue = append(o.Queue, b.Queue...)
	o.Sizes += b.Sizes
	o.Failed += b.Failed
	if o.FirstError == "" {
		o.FirstError = b.FirstError
	}
}

func percentile(s []int64, p float64) float64 {
	if len(s) == 0 {
		return 0
	}
	return float64(s[int(math.Ceil(p*float64(len(s))))-1]) / 1000
}

// Compute from the paired observations before summary sorts the two
// distributions independently. Acceptance always uses scheduled latency.
func (o *observation) writeBreakdown() map[string]any {
	requests := make([]int64, len(o.Latency))
	late, queued := 0, 0
	for i, us := range o.Latency {
		requests[i] = us - o.Queue[i]
		if us > 100_000 {
			late++
			if o.Queue[i] > 100_000 {
				queued++
			}
		}
	}
	sort.Slice(requests, func(i, j int) bool { return requests[i] < requests[j] })
	return map[string]any{"request_p99_ms": percentile(requests, .99), "over_100ms": late, "queued_over_100ms": queued}
}

func (o *observation) summary() map[string]any {
	sort.Slice(o.Latency, func(i, j int) bool { return o.Latency[i] < o.Latency[j] })
	sort.Slice(o.Queue, func(i, j int) bool { return o.Queue[i] < o.Queue[j] })
	return map[string]any{"attempts": len(o.Latency), "failures": o.Failed, "first_error": o.FirstError, "bytes": o.Sizes,
		"p50_ms": percentile(o.Latency, .5), "p95_ms": percentile(o.Latency, .95), "p99_ms": percentile(o.Latency, .99),
		"max_ms": percentile(o.Latency, 1), "queue_p99_ms": percentile(o.Queue, .99), "queue_max_ms": percentile(o.Queue, 1)}
}

func send(client *http.Client, target string, body []byte) error {
	req, err := http.NewRequest("POST", target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return fmt.Errorf("%s: %s", resp.Status, msg)
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func panel(client *http.Client, target string, pool int, end int64, full, linear bool) (int, error) {
	expr := fmt.Sprintf("sum by (service) (rate(zm_http_requests_total{pool=\"%d\"}[5m]))", pool)
	u := target + "/api/v1/query_range?step=30s&start=" + strconv.FormatInt(end-3600, 10) + "&end=" + strconv.FormatInt(end, 10) + "&query=" + url.QueryEscape(expr)
	resp, err := client.Get(u)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	if resp.StatusCode != 200 {
		return len(b), fmt.Errorf("query %d: %.300s", resp.StatusCode, b)
	}
	var result struct {
		Status          string
		IsPartial       bool
		Warnings, Infos []string
		Data            struct {
			ResultType string
			Result     []struct {
				Metric map[string]string
				Values [][]any
			}
		}
	}
	if err = json.Unmarshal(b, &result); err != nil {
		return len(b), err
	}
	if linear && (result.Data.ResultType != "matrix" || len(result.Warnings)+len(result.Infos) != 0) {
		return len(b), fmt.Errorf("pool %d: unexpected response: %.300s", pool, b)
	}
	if result.Status != "success" || result.IsPartial || len(result.Data.Result) != 10 {
		return len(b), fmt.Errorf("pool %d: %d curves", pool, len(result.Data.Result))
	}
	services := map[string]bool{}
	for _, series := range result.Data.Result {
		key := series.Metric["service"]
		if len(series.Metric) != 1 || len(key) != 5 || !strings.HasPrefix(key, "svc-") || key[4] < '0' || key[4] > '9' || services[key] {
			return len(b), fmt.Errorf("pool %d: invalid service label %q", pool, key)
		}
		services[key] = true
		if len(series.Values) == 0 || (full && len(series.Values) != 121) {
			return len(b), fmt.Errorf("incomplete series for %d (%d points)", pool, len(series.Values))
		}
		for i, pt := range series.Values {
			if len(pt) != 2 {
				return len(b), fmt.Errorf("malformed data point for %d", pool)
			}
			t, ok := pt[0].(float64)
			if !ok || (full && t != float64(end-3600+int64(i)*30)) {
				return len(b), fmt.Errorf("unexpected step for pool %d: %v at %d", pool, pt[0], i)
			}
			s, ok := pt[1].(string)
			v, e := strconv.ParseFloat(s, 64)
			if !ok || e != nil || v <= 0 || math.IsInf(v, 0) || math.IsNaN(v) {
				return len(b), fmt.Errorf("invalid rate for %d: %v", pool, pt[1])
			}
			expected := float64(key[4]-'0'+1) * 100_000
			if linear && math.Abs(v-expected) > expected*1e-8 {
				return len(b), fmt.Errorf("pool %d, %s at %.0f: got %.12g, expected %.12g", pool, key, t, v, expected)
			}
		}
	}
	return len(b), nil
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "cluster-audit" {
		auditCluster(os.Args[2:])
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "query" {
		runQueries(os.Args[2:])
		return
	}
	base := flag.String("url", "http://127.0.0.1:8428", "base URL, or comma-separated writer endpoints")
	timeline := flag.Bool("timeline", false, "record latency by scheduled slot during a fixed-window placement change")
	window := flag.Bool("fixed-window", false, "stop issuing offers at the wall-clock deadline and report any shortfall")
	queryBase := flag.String("query-url", "", "separate HTTP endpoint(s) for the dashboard panels")
	series := flag.Int("series", 1000000, "active time series")
	rate := flag.Int("rate", 1000000, "offered samples per second")
	duration := flag.Int("seconds", 60, "measured seconds")
	warm := flag.Int("warm", 10, "unmeasured warm-up seconds")
	batch := flag.Int("batch", 2000, "points per HTTP request")
	workers := flag.Int("workers", 20, "concurrent write connections")
	panels := flag.Int("panels", 0, "concurrent panels every 10 seconds")
	period := flag.Duration("query-period", 10*time.Second, "time between scheduled panel waves")
	full := flag.Bool("full", false, "require all 121 points on every curve")
	dense := flag.Bool("dense", false, "prefill the complete panel history at the offered cadence and verify every value")
	varied := flag.Bool("varied", false, "vary individual counter increments while preserving an exact expected aggregate rate")
	churn := flag.Int("churn-every", 0, "replace labels in every Nth non-panel batch on each sweep (0 disables)")
	maxLag := flag.Duration("max-lag", 5*time.Second, "stop a saturated run once a sender lags this far")
	startMs := flag.Int64("base-ms", 0, "timestamp of first logical round")
	firstRound := flag.Int("round", 0, "initial sequence number, for continuing a seeded run")
	older := flag.String("archive-seed", "", "JSON tenant, pools and historical window ends for tiered verification")
	splitHistory := flag.Bool("split-history", false, "send every history timestamp as an independently sealed sweep")
	prepare := flag.Bool("prepare", false, "register all series before fixed-rate warm-up")
	barrier := flag.String("barrier", "", "synchronize the start of a paired read/write trial")
	liveCounter := flag.Bool("continue-counter", false, "continue a fixed-origin query fixture")
	flag.Parse()
	if *period < time.Millisecond || *period%time.Millisecond != 0 {
		panic("query-period must be a positive whole number of milliseconds")
	}
	if *series <= 0 || *batch <= 0 || *workers <= 0 || *series%*batch != 0 || *rate < *batch || *rate%*batch != 0 || *duration <= 0 || *warm < 0 || *panels < 0 || *panels*1000 > *series || *rate > *series*1000 {
		fmt.Fprintln(os.Stderr, "series and rate must be divisible by batch; panels require 1,000 series each; minimum interval is 1ms")
		os.Exit(2)
	}
	if *dense && (!*prepare || *startMs != 0 || *firstRound != 0 || *rate*60 < *series) {
		panic("dense verification needs -prepare, auto timestamps, and a per-series interval of at most 60s")
	}
	if *varied && (!*dense || *series*1000 / *rate < 256 || *batch%20 != 0) {
		panic("varied counters require dense mode, a minimum 256ms interval and complete host pairs")
	}
	if *churn != 0 && (*churn < 2 || !*prepare || *batch%1000 != 0 || *churn > *series / *batch || *panels*1000 == *series) {
		panic("churn requires -prepare, a whole number of pools per batch and a period of 2 or more batches")
	}
	targets := strings.Split(strings.TrimRight(*base, "/"), ",")
	queryTargets := targets
	if *queryBase != "" {
		queryTargets = strings.Split(strings.TrimRight(*queryBase, "/"), ",")
	}
	client := tenant.Client(&http.Client{Transport: &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 512, DisableCompression: true}, Timeout: 30 * time.Second})
	pre := time.Now()
	frames := make([]frame, *series / *batch)
	var builders sync.WaitGroup
	for worker := 0; worker < *workers; worker++ {
		builders.Go(func() {
			for i := worker; i < len(frames); i += *workers {
				frames[i] = makeFrame(i**batch, *batch)
				if *window {
					frames[i] = frames[i].packed()
				}
			}
		})
	}
	builders.Wait()
	fmt.Fprintf(os.Stderr, "built %d frames in %s\n", len(frames), time.Since(pre))
	var origin int64
	if *liveCounter {
		if *startMs == 0 || *prepare || *panels != 0 || *warm != 0 {
			panic("continuing a query fixture requires base-ms, no preparation, no panels and no warmup")
		}
		origin = *startMs
		*varied = true
	}
	var history *archiveSeed
	if *older != "" {
		if err := json.Unmarshal([]byte(*older), &history); err != nil || !*dense || !history.valid(*series, time.Now().UnixMilli()) {
			panic("invalid archive seed")
		}
	}
	if *splitHistory && (history == nil || history.Pools*panelWidth != *series || !*window || *barrier == "") {
		panic("split history needs all series, a fixed window and a coordinator")
	}
	panelSeed, panelSeedRate := 0, 0
	if *prepare || *liveCounter {
		begin := time.Now()
		seedTime := begin.Add(-75 * time.Minute).UnixMilli()
		if *liveCounter {
			// Warm a complete sweep after reopening the fixture. This point
			// lies after all fixed history queries and before timed writes.
			seedTime = origin - 1000
		}
		if *dense {
			origin = begin.Unix() / 30 * 30_000
			*startMs = origin
			*full = true
			seedTime = origin - 4_500_000
		}
		if *splitHistory {
			prepareHistory(client, targets, frames, history, *batch, *workers, *barrier)
		}
		for w := 0; w < *workers; w++ {
			builders.Go(func() {
				var dst, raw []byte
				for j := w; j < len(frames); j += *workers {
					f := frames[j]
					if history != nil && !*splitHistory && j**batch < history.Pools*panelWidth {
						f = metricFrame(panelCounter, j**batch, *batch, 0, history)
					} else if *window {
						f = f.unpack(&raw)
					}
					dst = f.fill(j**batch, *firstRound, seedTime, origin, *varied, dst[:cap(dst)])
					if err := send(client, targets[j%len(targets)]+"/api/v1/write", dst); err != nil {
						panic(err)
					}
				}
			})
		}
		builders.Wait()
		fmt.Fprintf(os.Stderr, "registered %d series in %s at t=%d\n", *series, time.Since(begin), seedTime)
		*firstRound++
		if *panels > 0 && *full {
			panelSeed = 405
			if *dense {
				panelSeed = (4050**rate + *series - 1) / *series
			}
			if *splitHistory {
				panelSeedRate = 2_000_000
			}
			preparePanels(client, targets[0], *panels, *workers, panelSeed, *series, *rate, origin, *varied, panelSeedRate)
			*firstRound += panelSeed
			fmt.Fprintf(os.Stderr, "prepared %d points per panel series for %d panels in %s\n", panelSeed, *panels, time.Since(begin))
		}
		if *window {
			// Release the temporary history encoder buffers before the clock
			// starts. The regular Remote Write frames remain resident.
			debug.FreeOSMemory()
		}
		time.Sleep(2 * time.Second)
	}
	obs := make([]observation, *workers)
	roundCount := int((time.Duration(*duration)*time.Second + *period - 1) / *period)
	qobs := make([]observation, roundCount*(*panels))
	wait := 3 * time.Minute
	if history != nil {
		// All shards must publish the first cold window before the timed trial.
		wait = 5*time.Minute + max(time.Duration(0), time.Until(time.Unix(history.Ends[0]+7200, 0)))
	}
	start := trialStartWithin(*barrier, "writer", wait)
	if *startMs == 0 {
		*startMs = start.UnixMilli() - 1000
	}
	measured := start.Add(time.Duration(*warm) * time.Second)
	end := measured.Add(time.Duration(*duration) * time.Second)
	warmup := *warm * *rate / *batch
	total := (*warm + *duration) * *rate / *batch
	var writeTimes, wakeTimes, queueTimes []int64
	if *timeline {
		if !*window {
			panic("-timeline requires -fixed-window")
		}
		writeTimes = make([]int64, total-warmup)
		if *splitHistory {
			wakeTimes = make([]int64, len(writeTimes))
			queueTimes = make([]int64, len(writeTimes))
		}
	}
	var issued, done, failures, creations atomic.Int64
	var windowPoints, windowQueries atomic.Int64
	var next, lagMax atomic.Int64
	owners := make([]sync.Mutex, len(frames))
	var stopped atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var group sync.WaitGroup
	go func() {
		for tick := time.NewTicker(5 * time.Second); ; {
			select {
			case <-ctx.Done():
				tick.Stop()
				return
			case now := <-tick.C:
				fmt.Fprintf(os.Stderr, "elapsed=%.2fs sent=%d ack=%d failed=%d queue_max_ms=%.3f\n", now.Sub(measured).Seconds(), issued.Load(), done.Load(), failures.Load(), float64(lagMax.Swap(0))/1000)
			}
		}
	}()
	for w := 0; w < *workers; w++ {
		group.Go(func() {
			var encoded, raw []byte
			for !stopped.Load() {
				i := int(next.Add(1) - 1)
				if i >= total {
					return
				}
				deadline := start.Add(time.Duration(int64(i) * int64(time.Second) / int64(*rate / *batch)))
				j := i % len(frames)
				round := i / len(frames)
				ts := *startMs + int64(round)*int64(*series)*1000/int64(*rate)
				if *window {
					waitForOffer(deadline)
				} else {
					time.Sleep(time.Until(deadline))
				}
				var awake time.Time
				if *window {
					awake = time.Now()
					if !awake.Before(end) {
						return
					}
				}
				if !*window && time.Since(deadline) > *maxLag {
					stopped.Store(true)
					cancel()
					break
				}
				current := frames[j]
				fresh := churnBatch(j, *batch, *panels, *churn)
				if fresh {
					current = frameGeneration(j**batch, *batch, round+1)
				} else if *window {
					current = current.unpack(&raw)
				}
				if cap(encoded) < snappy.MaxEncodedLen(len(current.data)) {
					encoded = make([]byte, snappy.MaxEncodedLen(len(current.data)))
				}
				owners[j].Lock()
				body := current.fill(j**batch, round+*firstRound, ts, origin, *varied, encoded[:cap(encoded)])
				owners[j].Unlock()
				sent := time.Now()
				if *window && !sent.Before(end) {
					return
				}
				lag := sent.Sub(deadline).Microseconds()
				for old := lagMax.Load(); old < lag && !lagMax.CompareAndSwap(old, lag); old = lagMax.Load() {
				}
				issued.Add(int64(*batch))
				err := send(client, targets[i%len(targets)]+"/api/v1/write", body)
				ack := time.Now()
				if err == nil {
					done.Add(int64(*batch))
					if i >= warmup && ack.Before(end) {
						windowPoints.Add(int64(*batch))
					}
					if fresh {
						creations.Add(int64(*batch))
					}
				} else {
					failures.Add(1)
					if failures.Load() > 8 {
						stopped.Store(true)
						cancel()
					}
				}
				if i >= warmup || err != nil {
					obs[w].record(sent, deadline, ack, len(body), err)
					if *timeline && i >= warmup {
						writeTimes[i-warmup] = obs[w].Latency[len(obs[w].Latency)-1]
						if wakeTimes != nil {
							// Preserve paired observations before sorting the marginal
							// distributions. All offsets start at the scheduled time.
							wakeTimes[i-warmup] = awake.Sub(deadline).Microseconds()
							queueTimes[i-warmup] = lag
						}
					}
				}
			}
		})
	}
	var queryGroup sync.WaitGroup
	queryGroup.Go(func() {
		for r, at := 0, measured; at.Before(end); r, at = r+1, at.Add(*period) {
			if *panels == 0 {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(at)):
			}
			through := (at.Unix() - 15) / 30 * 30
			if *dense {
				through = (origin/1000 + int64(*warm) + int64(at.Sub(measured)/time.Second) - 15) / 30 * 30
			}
			for p := 0; p < *panels; p++ {
				queryGroup.Go(func() {
					sent := time.Now()
					size, err := panel(client, queryTargets[p%len(queryTargets)], p, through, *full, *dense)
					ack := time.Now()
					if err == nil && ack.Before(end) {
						windowQueries.Add(1)
					}
					qobs[r*(*panels)+p].record(sent, at, ack, size, err)
				})
			}
		}
	})
	group.Wait()
	completed := time.Now()
	queryGroup.Wait()
	queryDuration := time.Since(measured).Seconds()
	cancel()
	var wq, qq observation
	for i := range obs {
		wq.add(&obs[i])
	}
	var rounds []float64
	for i := range qobs {
		qq.add(&qobs[i])
		if len(qobs[i].Latency) > 0 {
			if i%*panels == 0 {
				rounds = append(rounds, 0)
			}
			rounds[len(rounds)-1] = math.Max(rounds[len(rounds)-1], float64(qobs[i].Latency[0])/1000)
		}
	}
	elapsed := math.Max(completed.Sub(measured).Seconds(), 0.000001)
	points := (int64(len(wq.Latency)) - wq.Failed) * int64(*batch)
	var breakdown map[string]any
	if *window {
		breakdown = wq.writeBreakdown()
	}
	report := map[string]any{"series": *series, "offered": *rate, "workers": *workers, "batch": *batch, "warm": *warm, "duration": *duration,
		"start_ms": *startMs, "round": *firstRound, "elapsed": elapsed, "stopped": stopped.Load(), "ack_including_warm": done.Load(),
		"dense": *dense, "varied": *varied, "panels": *panels, "panel_seed": panelSeed, "prepared": *prepare, "issued_including_warm": issued.Load(),
		"churn_every": *churn, "new_series_including_warm": creations.Load(),
		"measured_start_ms": measured.UnixMilli(), "dashboard_round_max_ms": rounds,
		"query_period_ms": period.Milliseconds(), "query_elapsed": queryDuration,
		"fixed_window": *window, "confirmed_in_window": windowPoints.Load(), "queries_in_window": windowQueries.Load(),
		"unsent":  int64(total**batch) - issued.Load(),
		"samples": points, "ack_per_sec": float64(points) / elapsed, "write": wq.summary(), "query": qq.summary()}
	if history != nil {
		report["archive_seed"] = history
		if *splitHistory {
			report["history_sweeps"] = len(history.Ends)
			report["panel_seed_rate"] = panelSeedRate
		}
	}
	if *window {
		report["write_breakdown"] = breakdown
	}
	if *timeline {
		queryTimes := make([]int64, len(qobs))
		for i := range qobs {
			if len(qobs[i].Latency) > 0 {
				queryTimes[i] = qobs[i].Latency[0]
			}
		}
		report["write_latency_us"] = writeTimes
		report["query_latency_us"] = queryTimes
		if wakeTimes != nil {
			report["write_wakeup_latency_us"] = wakeTimes
			report["write_queue_latency_us"] = queueTimes
		}
	}
	if *liveCounter {
		report["continued_counter"] = true
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		panic(err)
	}
}
