package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type observation struct {
	timings, queue []int64
	wire, raw      int64
	errors         int
	first          string
}

func (o *observation) record(latency, queue time.Duration, n sizes, e error) {
	o.timings = append(o.timings, latency.Microseconds())
	o.queue = append(o.queue, queue.Microseconds())
	if e != nil {
		if o.errors == 0 {
			o.first = e.Error()
		}
		o.errors++
		return
	}
	o.raw += int64(n.raw)
	o.wire += int64(n.wire)
}
func (o *observation) merge(b *observation) {
	o.timings = append(o.timings, b.timings...)
	o.queue = append(o.queue, b.queue...)
	o.raw += b.raw
	o.wire += b.wire
	o.errors += b.errors
	if o.first == "" {
		o.first = b.first
	}
}
func (o *observation) summary() map[string]any {
	sort.Slice(o.timings, func(i, j int) bool { return o.timings[i] < o.timings[j] })
	sort.Slice(o.queue, func(i, j int) bool { return o.queue[i] < o.queue[j] })
	q := func(v []int64, p float64) float64 {
		if len(v) == 0 {
			return 0
		}
		return float64(v[int(math.Ceil(float64(len(v))*p))-1]) / 1000
	}
	return map[string]any{"attempts": len(o.timings), "errors": o.errors, "first_error": o.first, "raw_bytes": o.raw, "wire_bytes": o.wire,
		"p50_ms": q(o.timings, .5), "p95_ms": q(o.timings, .95), "p99_ms": q(o.timings, .99), "max_ms": q(o.timings, 1),
		"queue_p99_ms": q(o.queue, .99), "queue_max_ms": q(o.queue, 1)}
}

type ledger struct {
	sync.Mutex
	dest    *os.File
	records *bufio.Writer
}

func openLedger(dir, name string) *ledger {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_EXCL|os.O_CREATE, 0644)
	if err != nil {
		panic(err)
	}
	if _, err = f.WriteString("ZMAC0001"); err != nil {
		panic(err)
	}
	return &ledger{dest: f, records: bufio.NewWriterSize(f, 32768)}
}
func (l *ledger) record(i, frame int, at, done time.Time, bytes int, queue time.Duration) {
	var row [32]byte
	binary.LittleEndian.PutUint32(row[:], uint32(i))
	binary.LittleEndian.PutUint32(row[4:], uint32(frame))
	binary.LittleEndian.PutUint64(row[8:], uint64(at.UnixMicro()))
	binary.LittleEndian.PutUint64(row[16:], uint64(done.UnixMicro()))
	binary.LittleEndian.PutUint32(row[24:], uint32(bytes))
	binary.LittleEndian.PutUint32(row[28:], uint32(queue.Microseconds()))
	l.Lock()
	defer l.Unlock()
	if _, err := l.records.Write(row[:]); err != nil {
		panic(err)
	}
}
func (l *ledger) close() {
	if err := l.records.Flush(); err != nil {
		panic(err)
	}
	if err := l.dest.Sync(); err != nil {
		panic(err)
	}
	if err := l.dest.Close(); err != nil {
		panic(err)
	}
}

// Keep each second aligned with the ledger even when the batch interval
// is a fraction of a nanosecond, e.g. at 510 batches per second.
func packetOffset(index, perSec int) time.Duration {
	return time.Duration(index/perSec)*time.Second +
		time.Duration(index%perSec)*time.Second/time.Duration(perSec)
}

func main() {
	url := flag.String("url", "", "ZeroMetrics base URL")
	addr := flag.String("grpc", "", "OTLP gRPC address")
	pools := flag.Int("pools", 10000, "number of 1000-series pools")
	threads := flag.Int("workers", 64, "concurrent senders")
	first := flag.Int64("base-ms", 0, "first live sample time in epoch ms")
	resume := flag.Int("resume", 0, "first complete round to send after downtime")
	warm := flag.Int("warm", 60, "warmup seconds")
	timed := flag.Int("seconds", 300, "measured seconds")
	overtime := flag.Int("overtime", 0, "continue after measurement for fault injection")
	dir := flag.String("out", "", "new ledger directory")
	panels := flag.Int("panels", 50, "number of 1-hour dashboard panels")
	flag.Parse()
	if *pools < 200 || *pools%200 != 0 || *warm < 0 || *timed <= 0 || (*timed|*warm) < 0 || *warm%10 != 0 || *timed%10 != 0 || *panels < 0 || *panels > 50 || *threads < 1 || *first%1000 != 0 {
		panic("invalid workload parameters")
	}
	sender, closeClient, err := clients(*url, *addr)
	if err != nil {
		panic(err)
	}
	defer closeClient()
	ack := openLedger(*dir, "acked.bin")
	uncertain := openLedger(*dir, "uncertain.bin")
	start := time.UnixMilli(*first).Add(time.Duration(*resume) * cadence)
	measured := start.Add(time.Duration(*warm) * time.Second)
	if time.Since(start) > time.Second {
		panic("start time has already passed")
	}
	perSec := *pools / 20
	total := (*warm + *timed + *overtime) * perSec
	var stopping atomic.Bool
	var accepted, failed, delayed, maxLag atomic.Int64
	finished := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-finished:
				return
			case now := <-ticker.C:
				fmt.Fprintf(os.Stderr, "elapsed=%.3f ack=%d late=%d failed=%d queue_max_ms=%.3f\n", now.Sub(measured).Seconds(), accepted.Load(), delayed.Load(), failed.Load(), float64(maxLag.Swap(0))/1000)
			}
		}
	}()
	var group sync.WaitGroup
	var next atomic.Int64
	write := make([]map[string]*observation, *threads)
	last := make([]time.Time, *threads)
	for w := range *threads {
		group.Go(func() {
			totals := make(map[string]*observation)
			var scratch encoder
			write[w] = totals
			// Claim the earliest remaining slot, including after a slow flush.
			// The absolute schedule remains fixed when all senders are busy.
			for {
				i := int(next.Add(1) - 1)
				if i >= total {
					return
				}
				at := start.Add(packetOffset(i, perSec))
				if d := time.Until(at); d > 0 {
					time.Sleep(d)
				}
				if stopping.Load() {
					return
				}
				sent := time.Now()
				lag := sent.Sub(at)
				for v := maxLag.Load(); v < lag.Microseconds() && !maxLag.CompareAndSwap(v, lag.Microseconds()); v = maxLag.Load() {
				}
				if lag > 5*time.Second {
					stopping.Store(true)
					fmt.Fprintf(os.Stderr, "queue exceeded 5s, stopped at packet %d\n", i)
					return
				}
				seq := i + *resume*(*pools/2)
				p := schedule(seq, *pools)
				size, e := sender.post(&scratch, p, *first, seed+seq/(*pools/2))
				done := time.Now()
				if e == nil {
					ack.record(seq, p.number, at, done, size.wire, lag)
					accepted.Add(batch)
					delayed.Add(2)
				} else {
					uncertain.record(seq, p.number, at, done, size.wire, lag)
					if failed.Add(1) == 1 {
						fmt.Fprintf(os.Stderr, "%d %s failed: %v\n", i, p.label, e)
					}
					stopping.Store(true)
				}
				if i >= *warm*perSec && i < (*warm+*timed)*perSec {
					obs := totals[p.label]
					if obs == nil {
						obs = new(observation)
						totals[p.label] = obs
					}
					obs.record(done.Sub(at), lag, size, e)
					last[w] = done
				}
			}
		})
	}
	queries := make([]observation, *panels*(*timed/10))
	var readers sync.WaitGroup
	stopQueries := make(chan struct{})
	readers.Go(func() {
		if *panels == 0 {
			return
		}
		for tick := range *timed / 10 {
			at := measured.Add(time.Duration(tick) * cadence)
			select {
			case <-time.After(time.Until(at)):
			case <-stopQueries:
				return
			}
			for p := range *panels {
				readers.Go(func() {
					sent := time.Now()
					n, e := sender.panel(*first, seed+*resume+*warm/10+tick, *pools, p)
					if e != nil {
						fmt.Fprintf(os.Stderr, "panel %d round %d: %v\n", p, tick, e)
					}
					queries[tick**panels+p].record(time.Since(at), sent.Sub(at), sizes{n, n}, e)
				})
			}
		}
	})
	group.Wait()
	close(finished)
	close(stopQueries)
	ack.close()
	uncertain.close()
	readers.Wait()
	var all, dashboard observation
	byProtocol := make(map[string]*observation)
	for _, m := range write {
		for k, v := range m {
			all.merge(v)
			if byProtocol[k] == nil {
				byProtocol[k] = new(observation)
			}
			byProtocol[k].merge(v)
		}
	}
	per := make(map[string]any)
	for label, o := range byProtocol {
		per[label] = o.summary()
	}
	maxima := make([]float64, *timed/10)
	for i, q := range queries {
		dashboard.merge(&q)
		if len(q.timings) > 0 {
			idx := i / (*panels)
			maxima[idx] = math.Max(maxima[idx], float64(q.timings[0])/1000)
		}
	}
	elapsed := 0.
	for _, t := range last {
		elapsed = math.Max(elapsed, t.Sub(measured).Seconds())
	}
	successful := (len(all.timings) - all.errors) * batch
	report := map[string]any{
		"pools": *pools, "base_ms": *first, "warm": *warm, "seconds": *timed, "panels": *panels, "workers": *threads,
		"total_confirmed": accepted.Load(), "total_late": delayed.Load(), "uncertain_requests": failed.Load(),
		"timed_samples": successful, "timed_late": successful / 1000, "elapsed": elapsed, "ack_per_sec": float64(successful) / math.Max(1e-9, elapsed),
		"write": all.summary(), "protocols": per, "query": dashboard.summary(), "dashboard_round_max_ms": maxima,
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		panic(err)
	}
}
