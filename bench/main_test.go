package main

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"testing"
)

func TestClusterAuditFractionalSweep(t *testing.T) {
	l := clusterLoad{Start: 1_800_000_000_000, Series: 5_000_000, Offered: 510_000}
	for round, input := range map[int]string{
		-1: `[1799999990.196,"1"]`,
		0:  `[1800000000,"1"]`,
		1:  `[1800000009.803,"1"]`,
		51: `[1800000500.0,"1"]`,
	} {
		var sample rawSample
		if err := sample.UnmarshalJSON([]byte(input)); err != nil || sample.ms != l.timestamp(round) {
			t.Fatalf("round %d got %d, want %d, err %v", round, sample.ms, l.timestamp(round), err)
		}
	}
	var sample rawSample
	if sample.UnmarshalJSON([]byte(`[1800000009.8031,"1"]`)) == nil {
		t.Fatal("accepted a sub-millisecond timestamp as an exact match")
	}
}

func TestClusterAuditOutOfOrderWindowCutoff(t *testing.T) {
	// One batch missed in each sweep, with later workers still completing.
	l := clusterLoad{Series: 4000, Offered: 400, Batch: 200, Warm: 10, Duration: 20,
		Issued: 11600, Ack: 11600, WriteTimes: make([]int64, 40)}
	for i := range l.WriteTimes {
		l.WriteTimes[i] = 23000
	}
	l.WriteTimes[1], l.WriteTimes[39] = 0, 0
	if err := l.schedule(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(l.rounds[1], []int{0, 2}) || !slices.Equal(l.rounds[2], []int{0, 1, 2}) ||
		!slices.Equal(l.rounds[19], []int{0, 1}) {
		t.Fatalf("incorrect recovery schedule %v", l.rounds)
	}
	l.WriteTimes[1] = 1
	if l.schedule() == nil {
		t.Fatal("accepted a timeline inconsistent with the ACK count")
	}
	l.WriteTimes = nil
	if l.schedule() == nil {
		t.Fatal("accepted a partial sweep without a timeline")
	}
}

// Both rate implementations see the same observation times within each
// service. Varying the individual counters must preserve the aggregate slope.
func TestVariedCounterOracle(t *testing.T) {
	const origin = int64(1798373100000)
	for _, rate := range []int64{2_000_000, 2_650_000, 9_500_000, 39_062_000} {
		previous := make([]float64, 1000)
		var lastTime int64
		for round := -2; round <= 120; round++ {
			ts := origin + int64(round)*10_000_000*1000/rate
			var increases [10]float64
			for host := 0; host < 1000; host++ {
				v := counter(9360000+host, round, ts, origin, true)
				d := v - previous[host]
				if d <= 0 {
					t.Fatalf("rate %d, round %d, host %d: increment %v", rate, round, host, d)
				}
				increases[host%10] += d
				previous[host] = v
			}
			if round > -2 {
				for service, d := range increases {
					want := float64((ts - lastTime) * 100 * int64(service+1))
					if d != want {
						t.Fatalf("service %d, round %d got %v want %v", service, round, d, want)
					}
				}
			}
			lastTime = ts
		}
	}
}

func TestTieredRegistrationDoesNotAlterRegularSeries(t *testing.T) {
	const origin = int64(1800000000000)
	history := archiveSeed{Tenant: 101, Pools: 1, Ends: []int64{1799992920, 1799993040, 1799993160}}
	f := metricFrame(panelCounter, 999, 2, 0, &history)
	f.fill(999, 0, origin-4500000, origin, true, nil)
	// A single registration batch straddles the last seeded pool.
	first, second := f.values[0], f.values[1]
	for j, end := range history.Ends {
		pos := int(first) - 18*(3-j)
		data := f.data[pos:]
		sweep := makeFrame(999, 1)
		sweep.historical(999, j, &history, nil)
		if !bytes.Equal(sweep.data[sweep.values[0]:], data[:15]) {
			t.Fatalf("split and combined history disagree for window %d", j)
		}
		value := math.Float64frombits(binary.LittleEndian.Uint64(data))
		stamp, n := binary.Uvarint(data[9:])
		if value != float64(10100000999+j*1000) || int64(stamp) != (end-1)*1000 || n != 6 {
			t.Fatalf("wrong history at %d: value=%g timestamp=%d", j, value, stamp)
		}
	}
	expected := makeFrame(1000, 1)
	expected.fill(1000, 0, origin-4500000, origin, true, nil)
	if !bytes.Equal(f.data[first+15:second+15], expected.data) {
		t.Fatal("history spilled into an unseeded series")
	}
}

func TestFixedWindowReusesTheSameWireFrames(t *testing.T) {
	const origin = int64(1798373100000)
	var scratch []byte
	for _, first := range []int{0, 9940000, 1000} {
		original := makeFrame(first, 2000)
		template := original.packed()
		for round := range 3 {
			ts := origin + int64(round)*10000
			want := original.fill(first, round, ts, origin, true, nil)
			got := template.unpack(&scratch).fill(first, round, ts, origin, true, nil)
			if !bytes.Equal(got, want) {
				t.Fatalf("wire bytes changed for series %d, round %d", first, round)
			}
		}
	}
}
