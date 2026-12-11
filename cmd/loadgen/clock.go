package main

import "golang.org/x/sys/unix"

// clockState is what the experiment runner needs to tell whether a node's
// clock runs at the right rate: CLOCK_MONOTONIC follows NTP frequency and tick
// adjustments while CLOCK_MONOTONIC_RAW does not, so their ratio over a run
// is the rate error of every duration measured on the node. A time-sync
// conflict on the development host held the kernel tick at about 9600 instead
// of 10000 and the monotonic clock 4 % slow.
type clockState struct {
	MonotonicNs int64   `json:"monotonic_ns"`
	RawNs       int64   `json:"raw_ns"`
	Tick        int64   `json:"tick"`
	FreqPPM     float64 `json:"freq_ppm"`
}

func readClock() (clockState, error) {
	var monotonic, raw unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &monotonic); err != nil {
		return clockState{}, err
	}
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC_RAW, &raw); err != nil {
		return clockState{}, err
	}
	// Modes 0 only reads the kernel's time adjustment state.
	var timex unix.Timex
	if _, err := unix.Adjtimex(&timex); err != nil {
		return clockState{}, err
	}
	return clockState{
		MonotonicNs: monotonic.Nano(), RawNs: raw.Nano(), Tick: int64(timex.Tick),
		// freq is in parts per million with a 16-bit fraction.
		FreqPPM: float64(timex.Freq) / 65536,
	}, nil
}
