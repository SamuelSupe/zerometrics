package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"zerometrics.local/bench/internal/tenant"
)

// Register older samples on the same label sets as the measured sweeps.
// The three event times cross the backfill cutoff in distinct windows.
type archiveSeed struct {
	Tenant int     `json:"tenant"`
	Pools  int     `json:"pools"`
	Ends   []int64 `json:"ends"`
}

func (s *archiveSeed) valid(series int, origin int64) bool {
	if s == nil || s.Pools < 1 || s.Pools > series/panelWidth || s.Tenant <= 0 || s.Tenant > 1_000_000 || len(s.Ends) != 3 {
		return false
	}
	for j, end := range s.Ends {
		if end < origin/1000-7200 || end > origin/1000-5400 || end%120 != 0 || (j > 0 && end != s.Ends[j-1]+120) {
			return false
		}
	}
	return true
}

func (s archiveSeed) value(id, j int) float64 {
	return float64(s.Tenant*100_000_000 + id/panelWidth*10_000 + j*panelWidth + id%panelWidth)
}

// Reconstruct the dense Remote Write schedule, including registration, history,
// warm-up and a possible final incomplete sweep. A failed HTTP request is
// ambiguous and cannot be certified using the sender's ACK count alone.
type clusterLoad struct {
	Series, Offered, Panels, Batch, Duration, Warm int
	Start                                          int64        `json:"start_ms"`
	PanelSeed                                      int          `json:"panel_seed"`
	Ack                                            int          `json:"ack_including_warm"`
	Issued                                         int          `json:"issued_including_warm"`
	WriteTimes                                     []int64      `json:"write_latency_us"`
	Archive                                        *archiveSeed `json:"archive_seed"`
	Dense, Varied, Prepared                        bool
	rounds                                         [][]int
}

// Concurrent workers can cross the window boundary out of order. An ACK
// count alone cannot tell which batch was skipped. Only the timed portion
// has a timeline, so require a complete warm-up and no uncertain writes.
func (l *clusterLoad) schedule() error {
	if l.Archive != nil && !l.Archive.valid(l.Series, l.Start) {
		return fmt.Errorf("invalid history in cluster timeline")
	}
	if l.Batch <= 0 || l.Offered <= 0 || l.Offered%l.Batch != 0 ||
		l.Series <= 0 || l.Series%l.Batch != 0 || l.Series < l.Offered || l.Series > 60*l.Offered ||
		l.Warm < 0 || l.Duration <= 0 || l.Warm+l.Duration > 600 || l.Issued != l.Ack {
		return fmt.Errorf("ambiguous cluster write schedule")
	}
	warm := l.Warm * l.Offered / l.Batch
	measured := l.Duration * l.Offered / l.Batch
	if len(l.WriteTimes) != measured && (len(l.WriteTimes) != 0 || l.Ack != (warm+measured)*l.Batch) {
		return fmt.Errorf("incomplete sender timeline")
	}
	l.rounds = make([][]int, l.Series/l.Batch)
	points := 0
	for i := range warm + measured {
		if i >= warm && len(l.WriteTimes) > 0 && l.WriteTimes[i-warm] == 0 {
			continue
		}
		batch := i % len(l.rounds)
		l.rounds[batch] = append(l.rounds[batch], i/len(l.rounds))
		points += l.Batch
	}
	if points != l.Ack {
		return fmt.Errorf("timeline accounts for %d points, got %d ACKs", points, l.Ack)
	}
	return nil
}

// History is written before the origin. Floor division is required on
// either side of zero even when a sweep has fractional milliseconds.
func (l *clusterLoad) timestamp(round int) int64 {
	t := int64(round) * int64(l.Series) * 1000
	if t < 0 {
		t -= int64(l.Offered) - 1
	}
	return l.Start + t/int64(l.Offered)
}

func (l *clusterLoad) check(pool int, doc rawResult) (int, error) {
	var seen [panelWidth]bool
	history := 0
	if pool < l.Panels {
		history = l.PanelSeed
	}
	n := 0
	for _, row := range doc.Data.Result {
		h, err := poolHost(row.Metric, panelCounter, pool, &seen)
		if err != nil {
			return 0, err
		}
		id := pool*panelWidth + h
		rounds := l.rounds[id/l.Batch]
		if l.Archive != nil && pool < l.Archive.Pools {
			if len(row.Values) < len(l.Archive.Ends) {
				return 0, fmt.Errorf("host %d: missing archive history", h)
			}
			for j, end := range l.Archive.Ends {
				p := row.Values[j]
				if p.ms != (end-1)*1000 || p.value != l.Archive.value(id, j) {
					return 0, fmt.Errorf("host %d: incorrect archive seed at %d", h, end)
				}
			}
			row.Values = row.Values[len(l.Archive.Ends):]
		}
		if len(row.Values) != 1+history+len(rounds) {
			return 0, fmt.Errorf("host %d: got %d points, expected %d", h, len(row.Values), 1+history+len(rounds))
		}
		for j, p := range row.Values {
			ts := l.timestamp(j - 1 - history)
			if j == 0 {
				ts = l.Start - 4_500_000
			} else if j > history {
				ts = l.timestamp(rounds[j-1-history])
			}
			want := counter(id, j, ts, l.Start, l.Varied)
			if p.ms != ts || p.value != want {
				return 0, fmt.Errorf("host %d point %d: got (%d,%g), expected (%d,%g)", h, j, p.ms, p.value, ts, want)
			}
		}
		n += len(row.Values)
	}
	return n, nil
}

const tierLast = panelCounter + ":zm:two:last"

func (s archiveSeed) checkWindows(pool int, doc rawResult) error {
	var seen [panelWidth]bool
	for _, row := range doc.Data.Result {
		h, err := poolHost(row.Metric, tierLast, pool, &seen)
		if err != nil {
			return err
		}
		if len(row.Values) != len(s.Ends) {
			return fmt.Errorf("host %d: got %d windows", h, len(row.Values))
		}
		for j, p := range row.Values {
			if p.ms != s.Ends[j]*1000 || p.value != s.value(pool*panelWidth+h, j) {
				return fmt.Errorf("host %d: bad archived last at %d", h, s.Ends[j])
			}
		}
	}
	return nil
}

func auditCluster(args []string) {
	flags := flag.NewFlagSet("cluster-audit", flag.ExitOnError)
	url := flags.String("url", "", "comma-separated select endpoints")
	load := flags.String("load", "", "JSON output from the dense writer")
	workers := flags.Int("workers", 8, "concurrent readers")
	rawOnly := flags.Bool("raw-only", false, "verify every original point without querying ZeroMetrics rollup names")
	flags.Parse(args)
	b, err := os.ReadFile(*load)
	if err != nil {
		panic(err)
	}
	var l clusterLoad
	if err = json.Unmarshal(b, &l); err != nil {
		panic(err)
	}
	if !l.Dense || !l.Prepared || l.Series <= 0 || l.Series%panelWidth != 0 || *workers <= 0 || *url == "" {
		panic("expected an unambiguous dense fixture")
	}
	if err := l.schedule(); err != nil {
		panic(err)
	}
	client := tenant.Client(&http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *workers, DisableCompression: true}, Timeout: 30 * time.Second})
	endpoints := strings.Split(*url, ",")
	start := time.Now()
	var next, count, older, archived atomic.Int64
	var wg sync.WaitGroup
	for worker := range *workers {
		wg.Go(func() {
			c := queryConfig{client: client, url: endpoints[worker%len(endpoints)]}
			var buf bytes.Buffer
			for {
				pool := int(next.Add(1)) - 1
				if pool >= l.Series/panelWidth {
					return
				}
				span := 90
				if l.Archive != nil && pool < l.Archive.Pools {
					span = 150
				}
				doc, err := c.readPool(panelCounter, pool, l.Start/1000+int64(l.Warm+l.Duration), span, &buf)
				if err != nil {
					panic(fmt.Errorf("pool %d: %w", pool, err))
				}
				points, err := l.check(pool, doc)
				if err != nil {
					panic(fmt.Errorf("pool %d: %w", pool, err))
				}
				if l.Archive != nil && pool < l.Archive.Pools {
					older.Add(int64(len(doc.Data.Result) * len(l.Archive.Ends)))
				}
				if !*rawOnly && l.Archive != nil && pool < l.Archive.Pools {
					cold, err := c.readPool(tierLast, pool, l.Archive.Ends[2], 6, &buf)
					if err == nil {
						err = l.Archive.checkWindows(pool, cold)
					}
					if err != nil {
						panic(fmt.Errorf("archived pool %d: %w", pool, err))
					}
					archived.Add(int64(len(cold.Data.Result) * len(l.Archive.Ends)))
				}
				count.Add(int64(points))
				if pool%1000 == 999 {
					fmt.Fprintf(os.Stderr, "auditing pool %d of %d at %.2fs\n", pool+1, l.Series/panelWidth, time.Since(start).Seconds())
				}
			}
		})
	}
	wg.Wait()
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"series_checked": l.Series, "samples_checked": count.Load(), "elapsed": time.Since(start).Seconds(),
		"older_samples_checked": older.Load(), "archived_values_checked": archived.Load(),
	}); err != nil {
		panic(err)
	}
}
