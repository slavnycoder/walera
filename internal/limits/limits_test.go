package limits

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
)

func mkLimits(t *testing.T, globalCap, perUserCap int) *Limits {
	t.Helper()
	return New(Config{
		GlobalConcurrent:     globalCap,
		PerUserConcurrentMax: perUserCap,
	}, Deps{Logger: zerolog.Nop()})
}

func mkLimitsWithLogCapture(t *testing.T, globalCap, perUserCap int) (*Limits, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := zerolog.New(&buf)
	return New(Config{
		GlobalConcurrent:     globalCap,
		PerUserConcurrentMax: perUserCap,
	}, Deps{Logger: logger}), &buf
}

func TestLimits_AcquireGlobal_Succeeds_BelowCap(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 3, 2)
	for i := 0; i < 3; i++ {
		if !l.AcquireGlobal() {
			t.Fatalf("AcquireGlobal #%d: got false; want true", i)
		}
	}
}

func TestLimits_AcquireGlobal_FailsAtCap(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 2, 2)
	for i := 0; i < 2; i++ {
		if !l.AcquireGlobal() {
			t.Fatalf("AcquireGlobal #%d: got false; want true", i)
		}
	}
	if l.AcquireGlobal() {
		t.Fatal("AcquireGlobal #3: got true; want false (cap exhausted)")
	}
}

func TestLimits_AcquireGlobal_RoundTrip(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 1, 2)
	if !l.AcquireGlobal() {
		t.Fatal("first acquire failed")
	}
	l.ReleaseGlobal()
	if !l.AcquireGlobal() {
		t.Fatal("second acquire (after release) failed — slot not reused")
	}
}

func TestLimits_AcquirePerUser_BelowCap(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 100, 2)
	ok, n := l.AcquirePerUser("u1")
	if !ok || n != 1 {
		t.Fatalf("first AcquirePerUser: got (%v, %d); want (true, 1)", ok, n)
	}
	ok, n = l.AcquirePerUser("u1")
	if !ok || n != 2 {
		t.Fatalf("second AcquirePerUser: got (%v, %d); want (true, 2)", ok, n)
	}
}

func TestLimits_AcquirePerUser_AtCap(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 100, 2)
	_, _ = l.AcquirePerUser("u1")
	_, _ = l.AcquirePerUser("u1")
	ok, n := l.AcquirePerUser("u1")
	if ok || n != 2 {
		t.Fatalf("overflow AcquirePerUser: got (%v, %d); want (false, 2)", ok, n)
	}
}

func TestLimits_AcquirePerUser_DifferentUsersIndependent(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 100, 1)
	if ok, _ := l.AcquirePerUser("u1"); !ok {
		t.Fatal("u1 first acquire failed")
	}
	if ok, _ := l.AcquirePerUser("u2"); !ok {
		t.Fatal("u2 first acquire failed (counters not independent)")
	}
}

func TestLimits_ReleasePerUser_Decrements(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 100, 2)
	_, _ = l.AcquirePerUser("u1")
	_, _ = l.AcquirePerUser("u1")
	l.ReleasePerUser("u1")

	ok, n := l.AcquirePerUser("u1")
	if !ok || n != 2 {
		t.Fatalf("acquire after release: got (%v, %d); want (true, 2)", ok, n)
	}
}

func TestReleaseGlobal_WithoutAcquire_LogsWarn(t *testing.T) {
	t.Parallel()
	l, buf := mkLimitsWithLogCapture(t, 10, 5)

	l.ReleaseGlobal()

	if !strings.Contains(buf.String(), "ReleaseGlobal without prior Acquire") {
		t.Errorf("expected Warn log; got %q", buf.String())
	}

	if !l.AcquireGlobal() {
		t.Error("AcquireGlobal failed after defensive ReleaseGlobal — counter went negative?")
	}
}

func TestLimits_ReleasePerUser_DefensiveWarn(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 100, 100)

	l.ReleasePerUser("never-seen-user")
}

func TestLimits_ReleasePerUser_ForgetsIdleKeys(t *testing.T) {
	t.Parallel()
	l := mkLimits(t, 100, 1)
	for i := range 50 {
		key := strconv.Itoa(i)
		if ok, _ := l.AcquirePerUser(key); !ok {
			t.Fatalf("acquire %s refused", key)
		}
		if ok, _ := l.AcquirePerUser(key); ok {
			t.Fatalf("second acquire %s admitted", key)
		}
		l.ReleasePerUser(key)
	}
	if n := len(l.perUser); n != 0 {
		t.Errorf("%d keys kept after their last release", n)
	}
}

func TestLimits_ReleasePerUser_NeverLogsKey(t *testing.T) {
	t.Parallel()
	l, buf := mkLimitsWithLogCapture(t, 1, 1)
	l.ReleasePerUser("secret-key")
	if got := buf.String(); !strings.Contains(got, "ReleasePerUser without prior Acquire") || strings.Contains(got, "secret-key") {
		t.Errorf("log = %q; want a warning without the key", got)
	}
}

func openingLimits(perUser, opening int) *Limits {
	return New(Config{GlobalConcurrent: 100, PerUserConcurrentMax: perUser, OpeningMax: opening, OpenWait: time.Minute},
		Deps{Logger: zerolog.Nop()})
}

func TestLimits_AcquireOpening_WaitsForRelease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		l := openingLimits(100, 1)
		release, ok := l.AcquireOpening(t.Context(), "a")
		if !ok {
			t.Fatal("the first was refused")
		}
		other, ok := l.AcquireOpening(t.Context(), "b")
		if !ok {
			t.Fatal("another key had to wait")
		}
		other()

		var second func()
		go func() { second, _ = l.AcquireOpening(t.Context(), "a") }()
		synctest.Wait()
		if second != nil {
			t.Fatal("the second did not wait")
		}
		release()
		release() // harmless
		synctest.Wait()
		if second == nil {
			t.Fatal("the second still waits")
		}
		second()
		if n := len(l.opening); n != 0 {
			t.Errorf("%d keys kept after their last release", n)
		}
	})
}

func TestLimits_AcquireOpening_Refuses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		perUser int
		leave   bool
		after   time.Duration
	}{
		{"timeout", 100, false, time.Minute},
		{"client left", 100, true, time.Second},
		{"too many requests", 1, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				l := openingLimits(tc.perUser, 1)
				release, _ := l.AcquireOpening(t.Context(), "a")
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.leave {
					time.AfterFunc(time.Second, cancel)
				}
				start := time.Now()
				if _, ok := l.AcquireOpening(ctx, "a"); ok {
					t.Fatal("admitted; want a refusal")
				}
				if d := time.Since(start); d != tc.after {
					t.Errorf("refused after %v; want %v", d, tc.after)
				}
				if n := l.opening["a"].requests; n != 1 {
					t.Errorf("requests counted = %d; want 1", n)
				}
				release()
				if n := len(l.opening); n != 0 {
					t.Errorf("%d keys kept", n)
				}
			})
		})
	}
}

func TestLimits_AcquireOpening_Concurrent(t *testing.T) {
	t.Parallel()
	const opening, requests = 3, 50
	l := openingLimits(requests, opening)
	var now atomic.Int64
	var wg sync.WaitGroup
	for range requests {
		wg.Go(func() {
			release, ok := l.AcquireOpening(t.Context(), "a")
			if !ok {
				t.Error("refused")
				return
			}
			if n := now.Add(1); n > opening {
				t.Errorf("%d at once; want at most %d", n, opening)
			}
			time.Sleep(time.Millisecond)
			now.Add(-1)
			release()
		})
	}
	wg.Wait()
	if n := len(l.opening); n != 0 {
		t.Errorf("%d keys kept", n)
	}
}
