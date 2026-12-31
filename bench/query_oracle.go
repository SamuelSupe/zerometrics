package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"sync"
)

type shape int

const (
	ratePanel shape = iota
	maxPanel
	minPanel
	countPanel
	sumPanel
	hourCount
	lastGauge
)

func (kind shape) name() string {
	return []string{"rate", "max_over_time", "min_over_time", "count_over_time", "sum_over_time", "count_1h", "gauge"}[kind]
}

func (kind shape) expr(pool, panels int) string {
	metric, group, matcher := panelGauge, "zone", ""
	if pool >= 0 {
		matcher = fmt.Sprintf("{pool=\"%d\"}", pool)
		group = "service"
		if kind == ratePanel || kind == hourCount || kind == countPanel {
			metric = panelCounter
		}
	} else if kind == ratePanel {
		// Select the dense subset of a 10M-series counter, using a real
		// label predicate rather than scanning a dedicated gauge metric.
		values := make([]string, panels)
		for i := range values {
			values[i] = strconv.Itoa(i)
		}
		metric, group = panelCounter, "service"
		matcher = "{pool=~\"" + strings.Join(values, "|") + "\"}"
	}
	selector := metric + matcher
	switch kind {
	case hourCount:
		selector = "count_over_time(" + selector + "[1h])"
	case lastGauge:
	default:
		selector = kind.name() + "(" + selector + "[5m])"
	}
	return "sum by (" + group + ") (" + selector + ")"
}

type queryCase struct {
	kind       shape
	path       string
	pool       int
	start, end int
	want       [][]int64
	known      sync.Map
}

// Slots are 10 seconds apart. Evaluation is every 30s, for exactly 121
// timestamps in each hour. The origin is one 2s scrape after the last sample.
func (c *queryConfig) request(kind shape, pool, shift int) *queryCase {
	end := int(c.origin/1000) - 600 + shift*10
	q := &queryCase{kind: kind, pool: pool, start: end, end: end}
	args := url.Values{"query": {kind.expr(pool, c.panels)}}
	if pool < 0 || kind == hourCount {
		args.Set("time", strconv.Itoa(end))
		q.path = "/api/v1/query?"
	} else {
		q.start -= 3600
		args.Set("start", strconv.Itoa(q.start))
		args.Set("end", strconv.Itoa(end))
		args.Set("step", "30")
		q.path = "/api/v1/query_range?"
	}
	q.path += args.Encode()
	n := 10
	if pool < 0 && kind != ratePanel {
		n = 4
	}
	q.want = make([][]int64, n)
	for i := range q.want {
		q.want[i] = make([]int64, (end-q.start)/30+1)
	}
	return q
}

func (c *queryConfig) cases() []*queryCase {
	var out []*queryCase
	switch c.profile {
	case "range", "mixed":
		for shift := 0; shift < 4; shift++ {
			for i := 0; i < c.panels; i++ {
				for j := 0; j < 6; j++ {
					pool := (i + j*(c.panels/6+1)) % c.panels
					out = append(out, c.request(shape(j), pool, (shift*15+pool*17+j*29)%60))
				}
			}
		}
	case "high":
		for shift := 0; shift < 60; shift++ {
			for _, kind := range []shape{maxPanel, minPanel, countPanel, sumPanel, lastGauge, ratePanel} {
				out = append(out, c.request(kind, -1, shift))
			}
		}
	case "dashboard":
		for shift := 0; shift < (c.seconds+9)/10; shift++ {
			for pool := 0; pool < c.panels; pool++ {
				// The shared range must end on a completed 30-second
				// step. VM may round off-grid timestamps when caching.
				out = append(out, c.request(shape(pool%5), pool, shift/3*3))
			}
		}
	default:
		panic("profile must be range, mixed, high or dashboard")
	}
	return out
}

const slots = 420

type expectedPanel struct {
	max, min, sum, last [slots][10]int64
}

// Compute expected results from the input stream before timing. This scalar
// oracle uses no database or implementation-specific query semantics.
func expectedGauge(pool int, high bool) *expectedPanel {
	var window [panelHistory]int64
	var result expectedPanel
	for host := 0; host < panelWidth; host++ {
		group := host % 10
		if high {
			group = (host / 10) % 4
		}
		for k := range window {
			window[k] = int64(gauge(pool*panelWidth+host, k, 0))
		}
		first := 0
		if high {
			first = 360
		}
		for i := first; i < slots; i++ {
			end := 150 + 5*i // inclusive
			lo, hi, sum := window[end], window[end], int64(0)
			for _, v := range window[end-149 : end+1] {
				lo = min(lo, v)
				hi = max(hi, v)
				sum += v
			}
			result.max[i][group] += hi
			result.min[i][group] += lo
			result.sum[i][group] += sum
			result.last[i][group] += window[end]
		}
	}
	return &result
}

func (c *queryConfig) expected(cases []*queryCase) {
	high := c.profile == "high"
	data := make([]*expectedPanel, c.panels)
	var wg sync.WaitGroup
	for worker := 0; worker < min(4, c.panels); worker++ {
		wg.Go(func() {
			for i := worker; i < c.panels; i += 4 {
				data[i] = expectedGauge(i, high)
			}
		})
	}
	wg.Wait()
	for _, q := range cases {
		for i, curve := range q.want {
			for j := range curve {
				slot := (q.start + 30*j - int(c.origin/1000) + 4200) / 10
				switch q.kind {
				case ratePanel:
					// The 100 counters per service form 50 pairs. Opposite
					// deviations cancel at every timestamp.
					curve[j] = 100_000 * int64(i+1)
					if high {
						curve[j] *= int64(c.panels)
					}
				case hourCount:
					curve[j] = 100 * 1800
				case countPanel:
					curve[j] = 100 * 150
					if high {
						curve[j] = int64(c.panels * 250 * 150)
					}
				default:
					panels := data
					if !high {
						panels = data[q.pool : q.pool+1]
					}
					for _, p := range panels {
						switch q.kind {
						case maxPanel:
							curve[j] += p.max[slot][i]
						case minPanel:
							curve[j] += p.min[slot][i]
						case sumPanel:
							curve[j] += p.sum[slot][i]
						case lastGauge:
							curve[j] += p.last[slot][i]
						}
					}
				}
			}
		}
	}
}

type queryPoint [2]json.RawMessage
type queryRow struct {
	Metric map[string]string `json:"metric"`
	Values []queryPoint      `json:"values"`
	Value  queryPoint        `json:"value"`
}

func (q *queryCase) check(data []byte) error {
	// Each distinct serialization is decoded and checked at least once per
	// URL. An altered byte, including a warning or label, triggers a recheck.
	digest := sha256.Sum256(data)
	if _, ok := q.known.Load(digest); ok {
		return nil
	}
	var doc struct {
		Status          string
		Warnings, Infos []string
		IsPartial       bool
		Data            struct {
			ResultType string
			Result     []queryRow
		}
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return err
	}
	kind, label, prefix := "matrix", "service", "svc-"
	if q.start == q.end {
		kind = "vector"
	}
	if q.pool < 0 && q.kind != ratePanel {
		label, prefix = "zone", "zone-"
	}
	if doc.Status != "success" || doc.IsPartial || doc.Data.ResultType != kind || len(doc.Data.Result) != len(q.want) || len(doc.Warnings)+len(doc.Infos) != 0 {
		return fmt.Errorf("unexpected response: %.350s", data)
	}
	seen := make([]bool, len(q.want))
	for _, row := range doc.Data.Result {
		key := row.Metric[label]
		if len(row.Metric) != 1 || len(key) != len(prefix)+1 || key[:len(prefix)] != prefix {
			return fmt.Errorf("unexpected labels %v", row.Metric)
		}
		i := int(key[len(prefix)] - '0')
		if i >= len(q.want) || seen[i] {
			return fmt.Errorf("invalid or duplicate group %s", key)
		}
		seen[i] = true
		points := row.Values
		if kind == "vector" {
			points = []queryPoint{row.Value}
		}
		if len(points) != len(q.want[i]) {
			return fmt.Errorf("%s: unexpected number of points: %d", key, len(points))
		}
		for j, point := range points {
			v := point[1]
			if len(v) < 3 || v[0] != '"' || v[len(v)-1] != '"' {
				return fmt.Errorf("invalid sample %s", v)
			}
			actual, err := strconv.ParseFloat(string(v[1:len(v)-1]), 64)
			want := float64(q.want[i][j])
			tol := 0.
			if q.kind == ratePanel {
				tol = 1e-12 * want
			}
			stamp, terr := strconv.ParseFloat(string(point[0]), 64)
			if err != nil || terr != nil || math.IsNaN(actual) || math.Abs(actual-want) > tol || stamp != float64(q.start+30*j) {
				return fmt.Errorf("%s[%d] got (%s,%s), want (%d,%.15g)", key, j, point[0], v, q.start+30*j, want)
			}
		}
	}
	q.known.Store(digest, true)
	return nil
}
