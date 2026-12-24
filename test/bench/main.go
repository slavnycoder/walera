//go:build linux

// Command bench loads Walera until it fails and records what it ran into.
// See docs in the Makefile targets bench-load and bench-capacity.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// summary is one scenario on one set of resources, a line of summary.jsonl.
type summary struct {
	Scenario string    `json:"scenario"`
	Unit     string    `json:"unit"`
	CPUs     string    `json:"cpus"`
	Memory   string    `json:"memory"`
	Env      []string  `json:"env,omitempty"`
	PGFlags  []string  `json:"pg_flags,omitempty"`
	PGCPUs   string    `json:"pg_cpus"`
	Median   float64   `json:"median"`
	Exact    bool      `json:"exact"`
	Unstable bool      `json:"unstable"` // the runs differ by more than 15 %
	Runs     []ceiling `json:"runs"`
	LastGood *result   `json:"last_good,omitempty"`
	FirstBad *result   `json:"first_bad,omitempty"`
}

func main() {
	var opt options
	names := flag.String("scenario", "", "comma-separated names; all by default")
	list := flag.Bool("list", false, "print the scenarios and exit")
	smoke := flag.Bool("smoke", false, "one step of each scenario at its smallest load")
	runs := flag.Int("runs", 3, "how many times to look for the ceiling")
	env := flag.String("env", "", "comma-separated NAME=value for Walera, e.g. GOGC=400")
	flag.Float64Var(&slowClientsRate, "slow-clients-rate", slowClientsRate, "tx/s of the slow-clients scenario")
	flag.StringVar(&opt.image, "image", "", "a Walera image to run instead of the profiled binary")
	flag.StringVar(&opt.sutBinary, "sut", "testbin/bench-sut", "the profiled binary")
	flag.StringVar(&opt.cpus, "cpus", "2", "CPUs of Walera")
	flag.StringVar(&opt.memory, "memory", "1g", "memory of Walera")
	flag.StringVar(&opt.pgCPUs, "pg-cpus", "0,1,8,9", "CPUs of PostgreSQL")
	pgFlags := flag.String("pg-flags", "", "comma-separated settings of PostgreSQL, e.g. fsync=off")
	flag.Parse()

	if *list {
		for _, s := range scenarios {
			fmt.Printf("%-22s %s\n", s.name, s.unit)
		}
		return
	}
	if *env != "" {
		opt.env = strings.Split(*env, ",")
	}
	if *pgFlags != "" {
		opt.pgFlags = strings.Split(*pgFlags, ",")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, opt, *names, *smoke, *runs); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func choose(names string) ([]scenario, error) {
	if names == "" {
		return scenarios, nil
	}
	var chosen []scenario
	for name := range strings.SplitSeq(names, ",") {
		i := slices.IndexFunc(scenarios, func(s scenario) bool { return s.name == name })
		if i < 0 {
			return nil, fmt.Errorf("no scenario %q; see -list", name)
		}
		chosen = append(chosen, scenarios[i])
	}
	return chosen, nil
}

func run(ctx context.Context, opt options, names string, smoke bool, runs int) (err error) {
	chosen, err := choose(names)
	if err != nil {
		return err
	}
	if opt.sutBinary, err = filepath.Abs(opt.sutBinary); err != nil {
		return err
	}
	// Of the whole machine: the stands of all checkouts share the label and the ports.
	lock, err := os.Create(filepath.Join(os.TempDir(), "walera-bench.lock"))
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("another stand is running: %w", err)
	}
	if err := removeLeftovers(ctx); err != nil {
		return err
	}
	if err := portsFree(waleraAddr, pprofAddr, authAddr, "127.0.0.1:"+pgPort); err != nil {
		return err
	}
	args := []string{"--shm-size", "1g",
		"-e", "POSTGRES_USER=walera", "-e", "POSTGRES_PASSWORD=walera", "postgres:19-alpine",
		"-c", "port=" + pgPort, "-c", "listen_addresses=127.0.0.1", "-c", "wal_level=logical", "-c", "max_connections=300"}
	for _, setting := range opt.pgFlags {
		args = append(args, "-c", setting)
	}
	postgres, err := runContainer(ctx, opt.pgCPUs, "4g", args...)
	if err != nil {
		return err
	}
	defer postgres.remove()
	if db, err = pgxpool.New(ctx, pgDSN); err != nil {
		return err
	}
	defer db.Close()
	if err := prepareDatabase(ctx); err != nil {
		return err
	}

	root := filepath.Join("testbin/bench", time.Now().Format("2006-01-02T15-04-05"))
	bad := 0
	for _, sc := range chosen {
		if smoke {
			p := sc.plan(sc.start)
			p.warm, p.window = min(p.warm, 2*time.Second), min(p.window, 5*time.Second)
			r, err := runStep(ctx, opt, postgres, sc.start, p, filepath.Join(root, sc.name))
			if err != nil {
				return fmt.Errorf("%s: %w", sc.name, err)
			}
			printStep(sc, r)
			if r.Outcome != passed {
				bad++
			}
			continue
		}
		s, err := measure(ctx, opt, postgres, sc, runs, root)
		if err != nil {
			return fmt.Errorf("%s: %w", sc.name, err)
		}
		if err := appendJSON(filepath.Join(root, "summary.jsonl"), s); err != nil {
			return err
		}
		fmt.Printf("== %s: %.4g %s, exact %t, unstable %t\n", s.Scenario, s.Median, s.Unit, s.Exact, s.Unstable)
	}
	if bad > 0 {
		return fmt.Errorf("%d scenarios do not pass at their smallest load", bad)
	}
	return nil
}

// portsFree keeps the stand from loading somebody else's server.
func portsFree(addrs ...string) error {
	for _, addr := range addrs {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return fmt.Errorf("the stand needs the port for itself: %w", err)
		}
		if err := ln.Close(); err != nil {
			return err
		}
	}
	return nil
}

// measure looks for the ceiling several times, each step on a fresh Walera.
func measure(ctx context.Context, opt options, postgres *container, sc scenario, runs int, root string) (summary, error) {
	s := summary{Scenario: sc.name, Unit: sc.unit, CPUs: opt.cpus, Memory: opt.memory, Env: opt.env, PGFlags: opt.pgFlags, PGCPUs: opt.pgCPUs}
	n := 0
	var broken error
	step := func(load float64) outcome {
		for try := 1; ; try++ {
			if broken = ctx.Err(); broken != nil {
				return invalid
			}
			n++
			dir := filepath.Join(root, sc.name, fmt.Sprintf("%03d-%.4g", n, load))
			r, err := runStep(ctx, opt, postgres, load, sc.plan(load), dir)
			if err != nil {
				broken = err
				return invalid
			}
			printStep(sc, r)
			switch r.Outcome {
			case passed:
				if s.LastGood == nil || load > s.LastGood.Load {
					s.LastGood = &r
				}
				return passed
			case failed:
				if s.FirstBad == nil || load < s.FirstBad.Load {
					s.FirstBad = &r
				}
				return failed
			case invalid:
			}
			if len(noise(r, len(cpuNames(opt.pgCPUs)))) == 0 || try == 3 {
				return invalid
			}
		}
	}
	start := sc.start
	for range runs {
		c := findCeiling(start, sc.limit, step)
		if broken != nil {
			return s, broken
		}
		s.Runs = append(s.Runs, c)
		if c.Load > 0 {
			start = max(sc.start, c.Load/2)
		}
	}
	s.Median, s.Exact, s.Unstable = summarize(s.Runs)
	return s, nil
}

func summarize(runs []ceiling) (median float64, exact, unstable bool) {
	sorted := slices.SortedFunc(slices.Values(runs), func(a, b ceiling) int { return cmp.Compare(a.Load, b.Load) })
	m := sorted[len(sorted)/2]
	spread := sorted[len(sorted)-1].Load - sorted[0].Load
	return m.Load, m.Exact, spread > 0.15*m.Load
}

func printStep(sc scenario, r result) {
	fmt.Printf("%-22s %8.4g %s: %s; %.0f frames/s, p99 %.0f ms, open p99 %.0f ms, CPU walera %.2f pg %.2f gen %.2f foreign %.2f+%.2f, peak %d MB %s\n",
		sc.name, r.Load, sc.unit, r.Outcome, r.FramesPS, r.P99ms, r.OpenP99, r.WaleraCPU, r.PostgresCPU, r.GeneratorCPU, r.ForeignCPU, r.ForeignPG, r.PeakMB,
		strings.Join(r.Reasons, "; "))
}

func appendJSON(file string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(append(raw, '\n'))
	return err
}
