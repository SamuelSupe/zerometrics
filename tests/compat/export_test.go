// Compiled only via a Go test overlay in the Prometheus v3.17.0 source tree.
// The upstream loader expands gaps, repeats, start timestamps, stale markers
// and custom histograms. The identical Snappy blocks go to both live servers.
package promqltest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"github.com/prometheus/prometheus/storage"
)

type capture struct {
	storage.AppenderV2
	table writev2.SymbolsTable
	req   writev2.Request
}

func (c *capture) Append(_ storage.SeriesRef, l labels.Labels, st, t int64, v float64, h *histogram.Histogram, fh *histogram.FloatHistogram, _ storage.AppendV2Options) (storage.SeriesRef, error) {
	ts := writev2.TimeSeries{LabelsRefs: c.table.SymbolizeLabels(l, nil)}
	switch {
	case fh != nil:
		ts.Histograms = []writev2.Histogram{writev2.FromFloatHistogram(st, t, fh)}
	case h != nil:
		ts.Histograms = []writev2.Histogram{writev2.FromIntHistogram(st, t, h)}
	default:
		ts.Samples = []writev2.Sample{{Timestamp: t, Value: v, StartTimestamp: st}}
	}
	c.req.Timeseries = append(c.req.Timeseries, ts)
	return storage.SeriesRef(len(c.req.Timeseries)), nil
}

func TestExportZeroMetricsCorpus(t *testing.T) {
	dest, err := os.Create(os.Getenv("ZM_CORPUS"))
	if err != nil {
		t.Fatal(err)
	}
	defer dest.Close()
	enc := json.NewEncoder(dest)
	emit := func(obj any) {
		if err := enc.Encode(obj); err != nil {
			t.Fatal(err)
		}
	}
	files, err := filepath.Glob("testdata/*.test")
	if err != nil || len(files) == 0 {
		t.Fatalf("no upstream test files: %v", err)
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		parsed := test{TB: t}
		if err := parsed.parse(string(data)); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		emit(map[string]any{"clear": filepath.Base(file)})
		for _, cmd := range parsed.cmds {
			switch x := cmd.(type) {
			case *clearCmd:
				emit(map[string]any{"clear": filepath.Base(file)})
			case *loadCmd:
				c := capture{table: writev2.NewSymbolTable()}
				if err := x.append(&c); err != nil {
					t.Fatal(err)
				}
				c.req.Symbols = c.table.Symbols()
				b, err := c.req.Marshal()
				if err != nil {
					t.Fatal(err)
				}
				emit(map[string]any{"block": snappy.Encode(nil, b), "count": len(c.req.Timeseries)})
			case *evalCmd:
				emit(map[string]any{"line": x.line, "expr": x.expr, "ordered": x.isOrdered(), "range": x.isRange, "start": x.start.UnixMilli(), "end": x.end.UnixMilli(), "step": x.step.Milliseconds()})
			}
		}
	}
}
