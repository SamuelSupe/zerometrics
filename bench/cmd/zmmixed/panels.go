package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/url"
	"strconv"
)

// Spread the dashboard over sources. The first pool per class has a
// 718-round gap, the second has a 30-round gap; the rest use two rounds.
func panelPool(n, pools int) (int, int) {
	switch {
	case n < 20:
		return 0, n
	case n < 40:
		return 1, pools*40/100 + n - 20
	case n < 45:
		return 2, pools*80/100 + n - 40
	default:
		return 3, pools*90/100 + n - 45
	}
}

// At most one withheld observation per host can affect a five-minute
// interval. All other streams are linear and contribute one increment / 10s.
// Reconstruct the affected host independently, including a Delta gap reset.
func withGap(end, hole int, delta bool) float64 {
	var first, previous, rise float64
	var a, b, n int
	for k := end - 29; k <= end; k++ {
		if k == hole {
			continue
		}
		value := float64(k + 1)
		if delta && k > hole {
			value = float64(k - hole)
		}
		if n == 0 {
			a = k
			first = value
		} else if value < previous {
			rise += previous
		}
		previous = value
		b = k
		n++
	}
	rise += previous - first
	span := float64((b - a) * 10)
	spacing := span / float64(n-1)
	prefix, suffix := float64((a-end+30)*10), float64((end-b)*10)
	if prefix >= spacing*1.1 {
		prefix = spacing / 2
	}
	if suffix >= spacing*1.1 {
		suffix = spacing / 2
	}
	if rise > 0 {
		prefix = math.Min(prefix, span*first/rise)
	}
	return rise * (span + prefix + suffix) / span / 300
}

func expected(pool, kind, end, latest int) [10]float64 {
	var values [10]float64
	for i := range values {
		values[i] = 10
	}
	for hole := end - 29; hole <= end; hole++ {
		if hole+delay(pool) > latest {
			values[hole%10] += withGap(end, hole, kind == 3) - .1
		}
	}
	if kind == 3 {
		for i := range values {
			values[i] *= float64(i%5 + 1)
		}
	}
	return values
}

func (s *sender) panel(base int64, current, pools, index int) (int, error) {
	kind, pool := panelPool(index, pools)
	expr := fmt.Sprintf("sum by (service) (rate(%s{pool=\"%d\"}[5m]))", names[kind], pool)
	end := stamp(base, current-3) / 1000
	path := fmt.Sprintf("/api/v1/query_range?step=30&start=%d&end=%d&query=%s", end-3600, end, url.QueryEscape(expr))
	resp, err := s.http.Get(s.url + path)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	n := len(body)
	var result struct {
		Status string
		Data   struct {
			ResultType string
			Result     []struct {
				Metric map[string]string
				Values [][]any
			}
		}
	}
	if resp.StatusCode != 200 || json.Unmarshal(body, &result) != nil || result.Status != "success" || result.Data.ResultType != "matrix" || len(result.Data.Result) != 10 {
		return n, fmt.Errorf("pool %d: %s, %.240s", pool, resp.Status, body)
	}
	var actual [121][10]float64
	var seen [10]bool
	for _, curve := range result.Data.Result {
		service := curve.Metric["service"]
		if len(curve.Metric) != 1 || len(service) != 5 || service[:4] != "svc-" || service[4] < '0' || service[4] > '9' || len(curve.Values) != 121 {
			return n, fmt.Errorf("pool %d: invalid labels or point count %q/%d", pool, service, len(curve.Values))
		}
		j := int(service[4] - '0')
		if seen[j] {
			return n, fmt.Errorf("repeated service %d", j)
		}
		seen[j] = true
		for i, p := range curve.Values {
			if len(p) != 2 || p[0] != float64(end-3600+int64(i)*30) {
				return n, fmt.Errorf("bad step for pool %d: %v", pool, p)
			}
			value, ok := p[1].(string)
			f, err := strconv.ParseFloat(value, 64)
			if !ok || err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
				return n, fmt.Errorf("bad rate for pool %d: %v", pool, p)
			}
			actual[i][j] = f
		}
	}
	// A panel can start on either side of the write to its pool. All 1210
	// values must match one snapshot, never independently chosen versions.
	var failure error
	for _, latest := range []int{current - 1, current, current - 2} {
		failure = nil
		for i, point := range actual {
			want := expected(pool, kind, current-3-(120-i)*3, latest)
			for j, value := range point {
				if math.Abs(value-want[j]) > 1e-7 {
					failure = fmt.Errorf("pool %d point %d svc-%d: got %.12f want %.12f (round %d sample %d)", pool, i, j, value, want[j], current, latest)
					break
				}
			}
			if failure != nil {
				break
			}
		}
		if failure == nil {
			return n, nil
		}
	}
	return n, failure
}
