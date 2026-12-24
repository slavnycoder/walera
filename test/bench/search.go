package main

// outcome is what one step says about the load it ran at.
type outcome int

const (
	passed outcome = iota
	failed
	invalid // the stand was the limit, not Walera
)

// ceiling is the highest load that passed. Exact is false when nothing failed
// above it: the stand or the scenario ended first.
type ceiling struct {
	Load  float64   `json:"load"`
	Exact bool      `json:"exact"`
	Dips  []float64 `json:"dips,omitempty"` // loads that failed although twice as much passed
}

const (
	precision  = 1.1 // the failed load is at most this many times the passed one
	maxHalving = 6
)

// findCeiling doubles the load from start until a step fails, then bisects.
// When start itself fails, it goes down first. A failure is final only if twice
// the load fails too: Walera batches writes, so more load can be easier.
func findCeiling(start, limit float64, step func(load float64) outcome) ceiling {
	good, bad := 0.0, 0.0
	var dips []float64
	for load, i := start, 0; good == 0; load, i = load/2, i+1 {
		if i > maxHalving {
			return ceiling{}
		}
		switch step(load) {
		case passed:
			good = load
		case failed:
			bad = load
		case invalid:
			return ceiling{}
		}
	}
	for bad == 0 {
		if good >= limit {
			return ceiling{Load: good, Dips: dips}
		}
		load := min(good*2, limit)
		switch step(load) {
		case passed:
			good = load
		case failed:
			if load*2 <= limit && step(load*2) == passed {
				dips = append(dips, load)
				good = load * 2
				continue
			}
			bad = load
		case invalid:
			// Something between the two may still be measured.
			c := bisect(good, load, false, step)
			c.Dips = dips
			return c
		}
	}
	c := bisect(good, bad, true, step)
	c.Dips = dips
	return c
}

func bisect(good, bad float64, exact bool, step func(load float64) outcome) ceiling {
	for bad/good > precision {
		mid := (good + bad) / 2
		switch step(mid) {
		case passed:
			good = mid
		case failed:
			bad, exact = mid, true
		case invalid:
			bad, exact = mid, false
		}
	}
	return ceiling{Load: good, Exact: exact}
}
