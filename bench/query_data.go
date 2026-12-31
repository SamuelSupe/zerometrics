package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"
)

// Use one shared origin across databases and trials. All the requests being
// compared end before the first live write, regardless of request latency.
const (
	panelHistory = 2250
	panelWidth   = 1000
	panelStepMS  = 2000
	panelGauge   = "zm_temperature_millis"
	panelCounter = "zm_http_requests_total"
)

type queryConfig struct {
	url, profile string
	origin       int64
	panels       int
	workers      int
	series       int
	seconds      int
	client       *http.Client
}

func gauge(id, k int, _ int64) float64 {
	// Unordered, exactly representable readings above and below zero.
	x := uint32(id+1)*0x9e3779b9 ^ uint32(k+1)*0x85ebca6b
	x = (x ^ (x >> 13)) * 0xc2b2ae35
	return float64(int((x^(x>>16))&0x1ffff) - 32768)
}

func (c *queryConfig) seed() {
	const batch = 2000
	if c.series < c.panels*panelWidth || c.series%batch != 0 {
		panic("series must cover all panels and be divisible by 2000")
	}
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < c.workers; w++ {
		wg.Go(func() {
			var dst []byte
			for id := w * batch; id < c.series; id += batch * c.workers {
				dst = makeFrame(id, batch).fill(id, 0, c.origin-4800000, c.origin, true, dst[:cap(dst)])
				if err := send(c.client, c.url+"/api/v1/write", dst); err != nil {
					panic(err)
				}
			}
		})
	}
	wg.Wait()
	fmt.Fprintf(os.Stderr, "registered %d counters in %s\n", c.series, time.Since(start))
	preparePanels(c.client, c.url, c.panels, c.workers, panelHistory, panelStepMS, 1000, c.origin, true, 0)
	prepareMetric(c.client, c.url, panelGauge, c.panels, c.workers, panelHistory, panelStepMS, 1000, c.origin, 0, gauge)
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"origin_ms": c.origin, "panels": c.panels, "counter_series": c.series, "gauge_series": c.panels * panelWidth,
		"points": c.series + 2*panelHistory*c.panels*panelWidth, "interval_ms": panelStepMS,
		"panel_history": panelHistory, "elapsed": time.Since(start).Seconds(),
	}); err != nil {
		panic(err)
	}
}
