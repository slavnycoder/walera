//go:build linux

package main

import (
	"math"
	"sync/atomic"
	"time"
)

// histogram counts durations from 1 µs in buckets 2% wide, for many goroutines at once.
type histogram struct {
	buckets [1100]atomic.Int64
	max     atomic.Int64
}

const bucketWidth = 1.02

func (h *histogram) add(d time.Duration) {
	us := max(float64(d.Microseconds()), 1)
	h.buckets[min(int(math.Log(us)/math.Log(bucketWidth)), len(h.buckets)-1)].Add(1)
	for old := h.max.Load(); int64(d) > old && !h.max.CompareAndSwap(old, int64(d)); old = h.max.Load() {
	}
}

func (h *histogram) count() (n int64) {
	for i := range h.buckets {
		n += h.buckets[i].Load()
	}
	return n
}

// quantile is the upper edge of the bucket q falls into, so it never flatters.
func (h *histogram) quantile(q float64) time.Duration {
	rank := int64(math.Ceil(q * float64(h.count())))
	if rank == 0 {
		return 0
	}
	for i := range len(h.buckets) - 1 { // the last one has no upper edge
		if rank -= h.buckets[i].Load(); rank <= 0 {
			edge := time.Duration(math.Pow(bucketWidth, float64(i+1)) * float64(time.Microsecond))
			return min(edge, time.Duration(h.max.Load()))
		}
	}
	return time.Duration(h.max.Load())
}
