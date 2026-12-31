package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestCheckedResponseCannotHideAlteredPoints(t *testing.T) {
	q := queryCase{kind: maxPanel, start: 12, end: 42, pool: 0, want: [][]int64{{15, 70}, {7, 11}}}
	const response = `{"status":"success","data":{"resultType":"matrix","result":[
	{"metric":{"service":"svc-1"},"values":[[12,"7"],[42,"11"]]},
	{"metric":{"service":"svc-0"},"values":[[12,"15"],[42,"70"]]}]}}`
	for range 2 {
		if err := q.check([]byte(response)); err != nil {
			t.Fatal(err)
		}
	}
	for old, changed := range map[string]string{
		"svc-1": "svc-0", "12,": "11,", "70": "71", "15": "NaN",
		"7" + `"],[42,"11`: "7", "success": "error",
		`"data":`:   `"warnings":["partial"],"data":`,
		`"status":`: `"isPartial":true,"status":`,
	} {
		if err := q.check([]byte(strings.Replace(response, old, changed, 1))); err == nil {
			t.Errorf("accepted %s -> %s", old, changed)
		}
	}
}

func TestReadScheduleAndCounterCancellation(t *testing.T) {
	c := queryConfig{profile: "range", panels: 50, seconds: 600, origin: 1798373100000}
	seen := map[string]bool{}
	perPanel := map[string]int{}
	for _, q := range c.cases() {
		if seen[q.path] || int64(q.start-300)*1000 < c.origin-panelHistory*panelStepMS || int64(q.end)*1000 >= c.origin-1000 {
			t.Fatalf("duplicate or out-of-fixture query %s", q.path)
		}
		seen[q.path] = true
		perPanel[fmt.Sprint(q.kind, q.pool)]++
	}
	if len(perPanel) != 6*c.panels {
		t.Fatal("missing query shape or pool")
	}
	for key, n := range perPanel {
		if n != 4 {
			t.Fatalf("%s: %d endpoints", key, n)
		}
	}
	// Both engines may differ in whether they use the sample exactly
	// on the left boundary. The stated rate must hold in both cases.
	for _, delta := range []int64{298000, 300000} {
		for _, end := range []int64{c.origin - 600000, c.origin - 10000} {
			var sum [10]int64
			for i := 0; i < panelWidth; i++ {
				d := counter(i, 0, end, c.origin, true) - counter(i, 0, end-delta, c.origin, true)
				sum[i%10] += int64(d)
			}
			for i, v := range sum {
				if v*1000 != int64(i+1)*100000*delta {
					t.Fatalf("service %d, span %d: %d", i, delta, v)
				}
			}
		}
	}
}

func TestDashboardGridAndWideCounterSelection(t *testing.T) {
	c := queryConfig{profile: "dashboard", seconds: 300, panels: 50, origin: 1798373100000}
	seen := make(map[string]int)
	for _, q := range c.cases() {
		if q.end%30 != 0 || q.start != q.end-3600 {
			t.Fatal(q.path)
		}
		seen[q.path]++
	}
	if len(seen) != 500 {
		t.Fatal(len(seen))
	}
	for key, n := range seen {
		if n != 3 {
			t.Fatalf("%s: %d refreshes", key, n)
		}
	}
	c.profile = "high"
	c.panels = 2
	requests := c.cases()
	c.expected(requests)
	for _, q := range requests {
		if q.kind == ratePanel && (len(q.want) != 10 || q.want[9][0] != 2_000_000) {
			t.Fatal(q.path, q.want)
		}
	}
}
