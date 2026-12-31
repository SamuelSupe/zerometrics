package main

import (
	"bytes"
	"testing"
	"time"
)

func TestPacketScheduleKeepsWarmupAndStopBoundaries(t *testing.T) {
	for _, rate := range []int{500, 510} {
		for _, second := range []int{30, 630} {
			index := second * rate
			boundary := time.Duration(second) * time.Second
			a, b, c := packetOffset(index-1, rate), packetOffset(index, rate), packetOffset(index+1, rate)
			if a >= boundary || b != boundary || c <= boundary {
				t.Fatalf("%d batches/s at %s: %s, %s, %s", rate, boundary, a, b, c)
			}
		}
	}
}

// The same sender can alternate protocols and pools with different label
// lengths. Neither an old symbol nor a delayed sample may survive reuse.
func TestScrapeBufferReuse(t *testing.T) {
	const base = int64(1798373100000)
	var shared encoder
	for i, p := range []packets{
		{kind: 0, number: 1999}, {kind: 1, number: 2010},
		{kind: 0, number: 0}, {kind: 1, number: 3987},
		{kind: 1, number: 2000}, {kind: 0, number: 1},
	} {
		step := seed + i*71
		var fresh encoder
		want, err := fresh.remote(p, base, step)
		if err != nil {
			t.Fatal(err)
		}
		got, err := shared.remote(p, base, step)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("batch %d, protocol v%d, pool %d: encoded bytes differ", i, p.kind+1, p.number*2)
		}
	}
}
