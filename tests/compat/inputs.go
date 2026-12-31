//go:build ignore

// Prometheus can permute series and symbol IDs between fixture exports.
// Compare all commands after remapping those IDs, preserving each series'
// original order, floating-point bits, native histograms and metadata.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"slices"

	"github.com/golang/snappy"
	v2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func canonical(name string) string {
	f, err := os.Open(name)
	check(err)
	defer f.Close()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 65536), 32<<20)
	sum := sha256.New()
	enc := json.NewEncoder(sum)
	lines, blocks, points := 0, 0, 0
	for scan.Scan() {
		var row map[string]json.RawMessage
		check(json.Unmarshal(scan.Bytes(), &row))
		lines++
		if payload, found := row["block"]; found {
			var compressed []byte
			check(json.Unmarshal(payload, &compressed))
			raw, err := snappy.Decode(nil, compressed)
			check(err)
			var req v2.Request
			check(req.Unmarshal(raw))
			old := slices.Clone(req.Symbols)
			slices.Sort(req.Symbols)
			idx := map[string]uint32{}
			for i, s := range req.Symbols {
				idx[s] = uint32(i)
			}
			for i := range req.Timeseries {
				ts := &req.Timeseries[i]
				if len(ts.Exemplars) != 0 || ts.Metadata.HelpRef != 0 || ts.Metadata.UnitRef != 0 {
					panic("unexpected fixture metadata")
				}
				for j, ref := range ts.LabelsRefs {
					ts.LabelsRefs[j] = idx[old[ref]]
				}
				points += len(ts.Samples) + len(ts.Histograms)
			}
			slices.SortStableFunc(req.Timeseries, func(a, b v2.TimeSeries) int { return slices.Compare(a.LabelsRefs, b.LabelsRefs) })
			wire, err := req.Marshal()
			check(err)
			row["block"], err = json.Marshal(wire)
			check(err)
			blocks++
		}
		check(enc.Encode(row))
	}
	check(scan.Err())
	return fmt.Sprintf("commands=%d loads=%d points=%d normalized_sha256=%x", lines, blocks, points, sum.Sum(nil))
}

func main() {
	if len(os.Args) < 3 {
		panic("expected at least two Prometheus corpus files")
	}
	var first string
	for _, path := range os.Args[1:] {
		actual := canonical(path)
		if first == "" {
			first = actual
		}
		fmt.Println(path, actual)
		if first != actual {
			panic("different fixtures")
		}
	}
	fmt.Printf("Verified %d equivalent Prometheus input corpora\n", len(os.Args)-1)
}
