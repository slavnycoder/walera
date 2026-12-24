//go:build linux

package main

import "testing"

func TestFindCeiling(t *testing.T) {
	// A server that fails above serverMax on a stand that gives up above standMax.
	for _, tc := range []struct {
		name                string
		start, limit        float64
		serverMax, standMax float64
		wantLow, wantHigh   float64
		wantExact           bool
	}{
		{"between two doublings", 10, 1e6, 700, 1e9, 700 / precision, 700, true},
		{"below the start", 100, 1e6, 7, 1e9, 7 / precision, 7, true},
		{"the scenario ends first", 10, 500, 1e9, 1e9, 500, 500, false},
		{"the stand ends first", 10, 1e6, 1e9, 700, 700 / precision, 700, false},
		{"the stand is weak at first, the server fails lower", 10, 1e6, 650, 1200, 650 / precision, 650, true},
		{"the stand is too weak to confirm the failure", 25, 1e6, 650, 1200, 650 / precision, 650, false},
		{"nothing works", 100, 1e6, 0, 1e9, 0, 0, false},
		{"the stand cannot start", 100, 1e6, 1e9, 1, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := findCeiling(tc.start, tc.limit, func(load float64) outcome {
				switch {
				case load > tc.standMax:
					return invalid
				case load > tc.serverMax:
					return failed
				}
				return passed
			})
			if got.Load < tc.wantLow || got.Load > tc.wantHigh || got.Exact != tc.wantExact {
				t.Errorf("got %+v, want a load in [%.0f, %.0f], exact %t", got, tc.wantLow, tc.wantHigh, tc.wantExact)
			}
		})
	}
}

func TestFindCeiling_Dip(t *testing.T) {
	got := findCeiling(25, 5000, func(load float64) outcome {
		if load == 100 || load > 650 {
			return failed
		}
		return passed
	})
	if got.Load < 650/precision || got.Load > 650 || !got.Exact || len(got.Dips) != 1 || got.Dips[0] != 100 {
		t.Errorf("got %+v, want about 650 with a dip at 100", got)
	}
}
