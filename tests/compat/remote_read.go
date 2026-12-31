//go:build ignore

// Run against the pinned upstream protobufs and chunk decoders.
package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func request(endpoint string, req *prompb.ReadRequest) (string, []byte) {
	payload, e := req.Marshal()
	must(e)
	r, e := http.NewRequest("POST", endpoint, bytes.NewReader(snappy.Encode(nil, payload)))
	must(e)
	r.Header.Set("Authorization", "Bearer "+os.Getenv("ZM_TEST_TOKEN"))
	r.Header.Set("X-Scope-OrgID", "101")
	r.Header.Set("Content-Encoding", "snappy")
	r.Header.Set("Content-Type", "application/x-protobuf")
	resp, e := (&http.Client{Timeout: 10 * time.Second}).Do(r)
	must(e)
	defer resp.Body.Close()
	data, e := io.ReadAll(resp.Body)
	must(e)
	if resp.StatusCode != 200 {
		panic(fmt.Sprint(resp.StatusCode, string(data)))
	}
	return resp.Header.Get("Content-Type"), data
}

type point struct {
	T    int64
	Bits uint64
}

func main() {
	t, e := strconv.ParseInt(os.Args[2], 10, 64)
	must(e)
	q := func(name string, start, end int64) *prompb.Query {
		return &prompb.Query{StartTimestampMs: start, EndTimestampMs: end,
			Matchers: []*prompb.LabelMatcher{{Name: "__name__", Value: name}}}
	}
	req := &prompb.ReadRequest{Queries: []*prompb.Query{
		q("rr_total", t, t+2), q("not_there", t, t+2), q("zm_latency", t, t+60000), q("zm_delta_total", t, t+60000),
	}}
	want := [][]point{
		{{t, math.Float64bits(1)}, {t + 1, 0x7ff0000000000002}, {t + 2, math.Float64bits(3)}},
		nil, {{t, math.Float64bits(2)}, {t + 60000, math.Float64bits(7)}},
		{{t, math.Float64bits(3)}, {t + 60000, math.Float64bits(11)}},
	}
	for _, mode := range [][]prompb.ReadRequest_ResponseType{nil, {99, 1, 0}, {0, 1}} {
		req.AcceptedResponseTypes = mode
		kind, body := request(os.Args[1]+"/api/v1/read", req)
		got := make([][]point, len(want))
		if len(mode) > 0 && mode[0] == 99 {
			if kind != "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse" {
				panic(kind)
			}
			for len(body) > 0 {
				n, p := binary.Uvarint(body)
				if p <= 0 || n == 0 || n > uint64(len(body)-p-4) {
					panic("bad length")
				}
				crc := binary.BigEndian.Uint32(body[p : p+4])
				data := body[p+4 : p+4+int(n)]
				body = body[p+4+int(n):]
				if crc != crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)) {
					panic("crc32c")
				}
				var frame prompb.ChunkedReadResponse
				must(frame.Unmarshal(data))
				i := frame.QueryIndex
				for _, row := range frame.ChunkedSeries {
					if len(row.Labels) == 0 || row.Labels[0].Value != req.Queries[i].Matchers[0].Value {
						panic("labels")
					}
					for _, c := range row.Chunks {
						chunk, e := chunkenc.FromData(chunkenc.Encoding(c.Type), c.Data)
						must(e)
						it := chunk.Iterator(nil)
						for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
							ts := it.AtT()
							var v float64
							if typ == chunkenc.ValFloat {
								_, v = it.At()
							} else {
								_, h := it.AtFloatHistogram(nil)
								v = h.Count
							}
							got[i] = append(got[i], point{ts, math.Float64bits(v)})
						}
						must(it.Err())
					}
				}
			}
		} else {
			if kind != "application/x-protobuf" {
				panic(kind)
			}
			uncompressed, e := snappy.Decode(nil, body)
			must(e)
			var reply prompb.ReadResponse
			must(reply.Unmarshal(uncompressed))
			if len(reply.Results) != len(want) {
				panic("query count")
			}
			for i, r := range reply.Results {
				for _, row := range r.Timeseries {
					for _, s := range row.Samples {
						got[i] = append(got[i], point{s.Timestamp, math.Float64bits(s.Value)})
					}
					for _, h := range row.Histograms {
						got[i] = append(got[i], point{h.Timestamp, math.Float64bits(h.ToFloatHistogram().Count)})
					}
				}
			}
		}
		if !reflect.DeepEqual(got, want) {
			panic(fmt.Sprintf("read %v got %v want %v", mode, got, want))
		}
	}
	fmt.Println("upstream protobuf, CRC32C, chunks, stale bits, inclusive bounds, empty subquery, Delta and histograms passed")
}
