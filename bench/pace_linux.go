package main

import (
	"syscall"
	"time"
)

// A fixed window with a 2 ms batch interval can lose its final offer to
// millisecond timer rounding alone. Park the goroutine for the long wait,
// then use the kernel timer for the last interval without busy waiting.
// Encoding, sending and both end-of-window checks still follow the deadline.
func waitForOffer(deadline time.Time) {
	const fine = 1500 * time.Microsecond
	if d := time.Until(deadline); d > fine {
		time.Sleep(d - fine)
	}
	for {
		d := time.Until(deadline)
		if d <= 0 {
			return
		}
		ts := syscall.NsecToTimespec(d.Nanoseconds())
		if err := syscall.Nanosleep(&ts, nil); err != nil && err != syscall.EINTR {
			time.Sleep(time.Until(deadline))
			return
		}
	}
}
