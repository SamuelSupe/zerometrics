//go:build !linux

package main

import "time"

func waitForOffer(deadline time.Time) {
	time.Sleep(time.Until(deadline))
}
