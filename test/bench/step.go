package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	waleraAddr = "127.0.0.1:18080"
	pprofAddr  = "127.0.0.1:18081"
	authAddr   = "127.0.0.1:18082"
	pgPort     = "55432"
	pgDSN      = "postgres://walera:walera@127.0.0.1:" + pgPort + "/walera?sslmode=disable"

	maxLatency   = time.Second // p99
	maxForeign   = 0.10        // of one CPU, taken by other programs beside Walera
	maxForeignPG = 0.10        // of all CPUs of PostgreSQL, which has room to spare
	maxGenerator = 0.80        // of the generator's CPUs
	maxLate      = 500 * time.Millisecond
	profileTime  = 10 * time.Second
	minDiskFree  = 30 << 30
)

// plan is the load of one step.
type plan struct {
	streams []*stream
	feeds   []feed
	storm   bool    // open all streams at once, after the others would have been
	churn   float64 // streams reopened per second
	auth    backend

	warm, window time.Duration
	drain        time.Duration
	anyLatency   bool // the scenario looks for another limit
}

type options struct {
	image     string // the published image; empty = the sut binary, with profiles
	sutBinary string
	cpus      string
	memory    string
	pgCPUs    string
	env       []string
	pgFlags   []string
}

// result is one step, as saved in result.json. CPU is in cores, over the window.
type result struct {
	Load     float64        `json:"load"`
	Outcome  string         `json:"outcome"`
	Reasons  []string       `json:"reasons,omitempty"`
	Streams  int            `json:"streams"`
	FramesPS float64        `json:"frames_per_s"`
	MBPS     float64        `json:"mb_per_s"`
	P50ms    float64        `json:"p50_ms"`
	P99ms    float64        `json:"p99_ms"`
	MaxMs    float64        `json:"max_ms"`
	OpenP99  float64        `json:"open_p99_ms"`
	OpenMax  float64        `json:"open_max_ms"`
	Died     string         `json:"died,omitempty"` // how the server ended, if it did
	Problems map[string]int `json:"problems,omitempty"`
	LateMs   float64        `json:"writer_late_ms"`

	WaleraCPU    float64 `json:"walera_cpu"`
	PostgresCPU  float64 `json:"postgres_cpu"`
	WalsenderCPU float64 `json:"walsender_cpu"`
	GeneratorCPU float64 `json:"generator_cpu"`
	ForeignCPU   float64 `json:"foreign_cpu"`    // on the CPUs of Walera
	ForeignPG    float64 `json:"foreign_pg_cpu"` // on the CPUs of PostgreSQL

	PeakMB   int64              `json:"walera_peak_mb"`
	AnonMB   int64              `json:"walera_anon_mb"` // heap and stacks at the end
	SocketMB int64              `json:"walera_socket_mb"`
	LagMB    []int64            `json:"wal_lag_mb"` // every 5 s
	Metrics  map[string]float64 `json:"metrics"`
	Roles    map[string]float64 `json:"roles,omitempty"` // cores by role, from the profile
}

// usage is a reading of every CPU clock the stand watches.
type usage struct {
	at                                time.Time
	walera, postgres, walsender, self time.Duration
	waleraCPUs, pgCPUs                time.Duration // busy with anything
}

func readUsage(walera, postgres *container, opt options) (usage, error) {
	waleraCPUs, err := busy(opt.cpus)
	if err != nil {
		return usage{}, err
	}
	pgCPUs, err := busy(opt.pgCPUs)
	if err != nil {
		return usage{}, err
	}
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return usage{}, err
	}
	return usage{
		at: time.Now(), walera: walera.cpu(), postgres: postgres.cpu(), walsender: postgres.walsenderCPU(),
		self: time.Duration(ru.Utime.Nano() + ru.Stime.Nano()), waleraCPUs: waleraCPUs, pgCPUs: pgCPUs,
	}, nil
}

// diskFree keeps the stand from filling the developer's disk.
func diskFree(path string, want uint64) error {
	var fs syscall.Statfs_t
	if err := syscall.Statfs(path, &fs); err != nil {
		return err
	}
	if free := fs.Bavail * uint64(fs.Bsize); free < want {
		return fmt.Errorf("only %d GB are free on %s", free>>30, path)
	}
	return nil
}

func startWalera(ctx context.Context, opt options) (*container, error) {
	args := []string{
		"-e", "WALERA_DATABASE_URL=" + pgDSN,
		"-e", "WALERA_TABLES=public.orders,public.docs,public.bulk",
		"-e", "WALERA_AUTH_URL=http://" + authAddr,
		"-e", "WALERA_AUTH_SECRET=" + authSecret,
		"-e", "WALERA_AUTH_ALLOW_PLAINTEXT=1",
		"-e", "WALERA_ADDR=" + waleraAddr,
	}
	for _, kv := range opt.env {
		args = append(args, "-e", kv)
	}
	if opt.image != "" {
		args = append(args, opt.image)
	} else {
		args = append(args, "-e", "BENCH_PPROF_ADDR="+pprofAddr, "-v", opt.sutBinary+":/sut:ro",
			"--entrypoint", "/sut", "gcr.io/distroless/static-debian12:nonroot")
	}
	c, err := runContainer(ctx, opt.cpus, opt.memory, args...)
	if err != nil {
		return nil, err
	}
	for range 300 {
		resp, err := http.Get("http://" + waleraAddr + "/readyz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return c, nil
			}
		}
		if state := c.state(ctx); state != "" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	logs, _ := docker(context.WithoutCancel(ctx), "logs", "--tail", "5", c.id)
	c.remove()
	return nil, fmt.Errorf("walera is not ready: %s", logs)
}

// runStep loads a fresh Walera and says how it went. An error means that the
// stand is broken; whatever Walera does is in the result.
func runStep(ctx context.Context, opt options, postgres *container, load float64, p plan, dir string) (res result, err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return res, err
	}
	res = result{Load: load, Streams: len(p.streams)}
	if err := diskFree("/", minDiskFree); err != nil {
		return res, err
	}
	if err := resetDatabase(ctx); err != nil {
		return res, err
	}
	ln, err := net.Listen("tcp", authAddr)
	if err != nil {
		return res, err
	}
	authServer := &http.Server{Handler: &p.auth, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = authServer.Serve(ln) }()
	defer authServer.Close()

	walera, err := startWalera(ctx, opt)
	if err != nil {
		return res, err
	}
	defer walera.remove()

	cl := newClients(waleraAddr)
	streamCtx, closeStreams := context.WithCancel(ctx)
	defer func() {
		closeStreams()
		for _, s := range p.streams {
			s.close()
		}
	}()
	if !p.storm {
		openAll(streamCtx, cl, p.streams, 100)
		if len(cl.snapshotProblems()) > 0 {
			return finish(ctx, res, p, cl, walera, usage{}, usage{}, opt, dir)
		}
	}

	stepCtx, stopFeeds := context.WithCancel(ctx)
	defer stopFeeds()
	var feeds, events sync.WaitGroup
	var feedErr error
	var lateNs atomic.Int64
	var once sync.Once
	for _, f := range p.feeds {
		wg := &feeds
		if f.count > 0 {
			wg = &events
		}
		wg.Go(func() {
			late, err := f.run(stepCtx, pgDSN)
			if err != nil {
				once.Do(func() { feedErr = err })
			}
			for old := lateNs.Load(); int64(late) > old && !lateNs.CompareAndSwap(old, int64(late)); old = lateNs.Load() {
			}
		})
	}
	if p.storm {
		feeds.Go(func() { openAll(streamCtx, cl, p.streams, len(p.streams)) })
	}
	if p.churn > 0 {
		feeds.Go(func() { churn(stepCtx, streamCtx, cl, p.streams, p.churn) })
	}

	time.Sleep(p.warm)
	cl.from.Store(time.Now().UnixNano())
	before, err := readUsage(walera, postgres, opt)
	if err != nil {
		return res, err
	}
	var profiles sync.WaitGroup
	if opt.image == "" {
		profiles.Go(func() {
			seconds := min(profileTime, p.window)
			res.Roles = cpuRoles(ctx, filepath.Join(dir, "cpu.pprof"), seconds)
		})
	}
	lagCtx, stopLag := context.WithCancel(ctx)
	defer stopLag()
	lag := make(chan []int64, 1)
	go func() { lag <- watchLag(lagCtx) }()

	for end := time.Now().Add(p.window); time.Now().Before(end) && walera.state(ctx) == ""; {
		time.Sleep(time.Second)
		res.PeakMB = max(res.PeakMB, walera.peakMB()) // gone together with a dead container
	}
	events.Wait() // a bulk update may outlast the window
	after, err := readUsage(walera, postgres, opt)
	if err != nil {
		return res, err
	}
	cl.to.Store(time.Now().UnixNano())
	profiles.Wait()
	stopLag()
	res.LagMB = <-lag
	if opt.image == "" {
		saveProfiles(ctx, dir)
	}
	stopFeeds()
	feeds.Wait()
	if feedErr != nil {
		return res, fmt.Errorf("writer: %w", feedErr)
	}
	res.LateMs = ms(time.Duration(lateNs.Load()))

	for end := time.Now().Add(p.drain); time.Now().Before(end) && walera.state(ctx) == ""; time.Sleep(100 * time.Millisecond) {
		if missing, err := undelivered(ctx, p.streams); err != nil {
			return res, err
		} else if missing == 0 {
			break
		}
	}
	return finish(ctx, res, p, cl, walera, before, after, opt, dir)
}

func finish(ctx context.Context, res result, p plan, cl *clients, walera *container, before, after usage, opt options, dir string) (result, error) {
	missing, err := undelivered(ctx, p.streams)
	if err != nil {
		return res, err
	}
	res.Problems = cl.snapshotProblems()
	if missing > 0 {
		res.Problems["streams without all their transactions"] = missing
	}
	res.Died = walera.state(ctx)
	if d := after.at.Sub(before.at).Seconds(); d > 0 && res.Died == "" {
		cores := func(a, b time.Duration) float64 { return round((b - a).Seconds() / d) }
		res.WaleraCPU = cores(before.walera, after.walera)
		res.PostgresCPU = cores(before.postgres, after.postgres)
		res.WalsenderCPU = cores(before.walsender, after.walsender)
		res.GeneratorCPU = cores(before.self, after.self)
		res.ForeignCPU = max(0, round(cores(before.waleraCPUs, after.waleraCPUs)-res.WaleraCPU))
		res.ForeignPG = max(0, round(cores(before.pgCPUs, after.pgCPUs)-res.PostgresCPU))
		window := time.Duration(cl.to.Load() - cl.from.Load()).Seconds()
		res.FramesPS = round(float64(cl.frames.Load()) / window)
		res.MBPS = round(float64(cl.bytes.Load()) / window / 1e6)
	}
	res.P50ms, res.P99ms, res.MaxMs = ms(cl.latency.quantile(0.5)), ms(cl.latency.quantile(0.99)), ms(cl.latency.quantile(1))
	res.OpenP99, res.OpenMax = ms(cl.opening.quantile(0.99)), ms(cl.opening.quantile(1))
	res.PeakMB = max(res.PeakMB, walera.peakMB())
	res.AnonMB = walera.field("memory.stat", "anon") >> 20
	res.SocketMB = walera.field("memory.stat", "sock") >> 20
	res.Metrics = scrape()
	logs, _ := docker(ctx, "logs", "--tail", "200", walera.id)
	_ = os.WriteFile(filepath.Join(dir, "walera.log"), []byte(logs), 0o600)

	var out outcome
	out, res.Reasons = judge(res, p.anyLatency, runtime.NumCPU(), countCPUs(opt.pgCPUs))
	res.Outcome = [...]string{"passed", "failed", "invalid"}[out]
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return res, err
	}
	return res, os.WriteFile(filepath.Join(dir, "result.json"), raw, 0o600)
}

// judge applies the rules of the spec. Trouble of the stand cannot make Walera
// look better or kill it, so it spoils only the other failures; a late writer
// spoils everything, because the load was not there.
func judge(r result, anyLatency bool, generatorCPUs, pgCPUs int) (outcome, []string) {
	var why, spoiled []string
	if r.P99ms > ms(maxLatency) && !anyLatency {
		why = append(why, fmt.Sprintf("p99 %.0f ms", r.P99ms))
	}
	for what, n := range r.Problems {
		why = append(why, fmt.Sprintf("%s (%d)", what, n))
	}
	if n := r.Metrics[`walera_auth_requests_total{result="unavailable"}`]; n > 0 {
		why = append(why, fmt.Sprintf("auth requests failed (%.0f)", n))
	}
	if lagGrows(r.LagMB) && !anyLatency {
		why = append(why, fmt.Sprintf("the WAL lag grows: %v MB", r.LagMB))
	}
	slices.Sort(why)

	if r.Died != "" {
		return failed, append([]string{r.Died}, why...)
	}
	if r.LateMs > ms(maxLate) {
		return invalid, append(why, fmt.Sprintf("the writer is %.0f ms late, PostgreSQL takes %.1f CPU", r.LateMs, r.PostgresCPU))
	}
	if len(why) == 0 {
		return passed, nil
	}
	if r.GeneratorCPU > maxGenerator*float64(generatorCPUs) {
		spoiled = append(spoiled, fmt.Sprintf("the generator takes %.1f CPU", r.GeneratorCPU))
	}
	spoiled = append(spoiled, noise(r, pgCPUs)...)
	if len(spoiled) > 0 {
		return invalid, append(why, spoiled...)
	}
	return failed, why
}

// noise is what other programs took; it may be gone on the next try.
func noise(r result, pgCPUs int) (why []string) {
	if r.ForeignCPU > maxForeign {
		why = append(why, fmt.Sprintf("other programs take %.2f CPU beside Walera", r.ForeignCPU))
	}
	if r.ForeignPG > maxForeignPG*float64(pgCPUs) {
		why = append(why, fmt.Sprintf("other programs take %.2f CPU beside PostgreSQL", r.ForeignPG))
	}
	return why
}

// lagGrows ignores the usual saw: positions are confirmed every 5 s.
func lagGrows(mb []int64) bool {
	if len(mb) < 4 {
		return false
	}
	last := mb[len(mb)-4:]
	return last[0] < last[1] && last[1] < last[2] && last[2] < last[3] && last[3] > 2*last[0] && last[3] > 16
}

func ms(d time.Duration) float64 { return round(float64(d) / float64(time.Millisecond)) }

func round(v float64) float64 {
	v, _ = strconv.ParseFloat(strconv.FormatFloat(v, 'f', 2, 64), 64)
	return v
}

func openAll(ctx context.Context, cl *clients, streams []*stream, parallel int) {
	var wg sync.WaitGroup
	slots := make(chan struct{}, parallel)
	for _, s := range streams {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := cl.open(ctx, s); err != nil && ctx.Err() == nil {
				cl.problem("not opened: " + cause(err))
			}
		})
	}
	wg.Wait()
}

// cause drops the addresses, which would make every error a kind of its own.
func cause(err error) string {
	var op *net.OpError
	if errors.As(err, &op) {
		return op.Op + ": " + op.Err.Error()
	}
	return err.Error()
}

// churn closes and reopens streams in turn; ctx stops it, the streams stay open.
func churn(ctx, streamCtx context.Context, cl *clients, streams []*stream, rate float64) {
	streams = slices.DeleteFunc(slices.Clone(streams), func(s *stream) bool { return s.row == 0 })
	var wg sync.WaitGroup
	defer wg.Wait()
	start := time.Now()
	for i := 0; ; i++ {
		select {
		case <-time.After(time.Until(start.Add(time.Duration(float64(i) / rate * float64(time.Second))))):
		case <-ctx.Done():
			return
		}
		if i >= len(streams) && i%len(streams) == 0 {
			wg.Wait() // a stream is never reopened by two at once
		}
		s := streams[i%len(streams)]
		wg.Go(func() {
			s.close()
			if err := cl.open(streamCtx, s); err != nil && streamCtx.Err() == nil {
				cl.problem("not reopened: " + cause(err))
			}
		})
	}
}

// undelivered counts the streams that still lack a transaction.
func undelivered(ctx context.Context, streams []*stream) (missing int, err error) {
	rows := make(map[int64]int64)
	for _, s := range streams {
		if s.group != nil && s.got.Load() != s.group.sent.Load() {
			missing++
		}
		if s.row != 0 {
			rows[s.row] = 0
		}
	}
	if len(rows) == 0 {
		return missing, nil
	}
	conn, err := pgx.Connect(ctx, pgDSN)
	if err != nil {
		return 0, err
	}
	defer conn.Close(ctx) //nolint:errcheck
	found, err := conn.Query(ctx, "SELECT id, version FROM orders")
	if err != nil {
		return 0, err
	}
	var id, version int64
	_, err = pgx.ForEachRow(found, []any{&id, &version}, func() error {
		if _, ok := rows[id]; ok {
			rows[id] = version
		}
		return nil
	})
	for _, s := range streams {
		if s.row != 0 && s.current() != rows[s.row] {
			missing++
		}
	}
	return missing, err
}

func watchLag(ctx context.Context) (mb []int64) {
	conn, err := pgx.Connect(ctx, pgDSN)
	if err != nil {
		return nil
	}
	defer conn.Close(context.WithoutCancel(ctx)) //nolint:errcheck
	for {
		var lag *int64
		err := conn.QueryRow(ctx, `SELECT max(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn))::bigint FROM pg_replication_slots`).Scan(&lag)
		if err != nil {
			return mb
		}
		if lag != nil {
			mb = append(mb, *lag>>20)
		}
		select {
		case <-time.After(5 * time.Second):
		case <-ctx.Done():
			return mb
		}
	}
}

// scrape keeps Walera's own metrics and the few of the runtime that explain a limit.
func scrape() map[string]float64 {
	out := make(map[string]float64)
	resp, err := http.Get("http://" + waleraAddr + "/metrics")
	if err != nil {
		return out
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	for line := range strings.Lines(string(raw)) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch base, _, _ := strings.Cut(name, "{"); {
		case strings.HasPrefix(base, "walera_"):
		case base == "go_goroutines", base == "go_memstats_heap_inuse_bytes", base == "go_memstats_stack_inuse_bytes",
			base == "go_cpu_classes_gc_total_cpu_seconds_total", base == "go_gc_cycles_total_gc_cycles_total":
		default:
			continue
		}
		if v, err := strconv.ParseFloat(value, 64); err == nil && v != 0 {
			out[name] = v
		}
	}
	return out
}
