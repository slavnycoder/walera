//go:build linux

package main

import (
	"testing"
	"time"
)

func TestHistogram(t *testing.T) {
	var h histogram
	if got := h.quantile(0.99); got != 0 {
		t.Errorf("empty: got %v, want 0", got)
	}
	for i := 1; i <= 1000; i++ {
		h.add(time.Duration(i) * time.Millisecond)
	}
	for _, tc := range []struct {
		q    float64
		want time.Duration
	}{{0.5, 500 * time.Millisecond}, {0.99, 990 * time.Millisecond}, {1, time.Second}} {
		if got := h.quantile(tc.q); got < tc.want || float64(got) > float64(tc.want)*1.03 {
			t.Errorf("quantile %v: got %v, want %v or up to 3%% more", tc.q, got, tc.want)
		}
	}
	h.add(-time.Second) // clocks step back
	h.add(24 * time.Hour)
	if got := h.quantile(1); got != 24*time.Hour {
		t.Errorf("max: got %v, want 24h", got)
	}
}
