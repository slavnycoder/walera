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

func newLimits(global, perUser int) (*Limits, *bytes.Buffer) {
	var log bytes.Buffer
	return New(Config{GlobalConcurrent: global, PerUserConcurrentMax: perUser}, Deps{Logger: zerolog.New(&log)}), &log
}

func TestLimits_Global(t *testing.T) {
	t.Parallel()
	l, _ := newLimits(2, 1)
	for range 2 {
		if !l.AcquireGlobal() {
			t.Fatal("refused below the limit")
		}
	}
	if l.AcquireGlobal() {
		t.Fatal("admitted over the limit")
	}
	l.ReleaseGlobal()
	if !l.AcquireGlobal() {
		t.Fatal("refused after a release")
	}
}

func TestLimits_ReleaseGlobal_WithoutAcquire(t *testing.T) {
	t.Parallel()
	l, log := newLimits(1, 1)
	l.ReleaseGlobal()
	if !strings.Contains(log.String(), "ReleaseGlobal without prior Acquire") {
		t.Errorf("log = %q; want a warning", log)
	}
}

func TestLimits_PerUser(t *testing.T) {
	t.Parallel()
	l, _ := newLimits(1, 2)
	for i := range 50 { // each user has a limit of its own
		user := strconv.Itoa(i)
		for range 2 {
			if !l.AcquirePerUser(user) {
				t.Fatalf("user %s refused below the limit", user)
			}
		}
		if l.AcquirePerUser(user) {
			t.Fatalf("user %s admitted over the limit", user)
		}
		l.ReleasePerUser(user)
		if !l.AcquirePerUser(user) || l.AcquirePerUser(user) {
			t.Fatalf("user %s: a release must free one place", user)
		}
		l.ReleasePerUser(user)
		l.ReleasePerUser(user)
	}
	if n := len(l.perUser); n != 0 {
		t.Errorf("%d keys kept after their last release", n)
	}
}

func TestLimits_ReleasePerUser_NeverLogsKey(t *testing.T) {
	t.Parallel()
	l, log := newLimits(1, 1)
	l.ReleasePerUser("secret-key")
	if got := log.String(); !strings.Contains(got, "ReleasePerUser without prior Acquire") || strings.Contains(got, "secret-key") {
		t.Errorf("log = %q; want a warning without the key", got)
	}
}

func openingLimits(perUser, opening int) *Limits {
	return New(Config{GlobalConcurrent: 100, PerUserConcurrentMax: perUser, OpeningMax: opening, OpenWait: time.Minute, OpeningGlobalMax: 100},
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

// Clients choose the keys, so many keys must not mean many answers in memory.
func TestLimits_AcquireOpening_Overall(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		l := New(Config{PerUserConcurrentMax: 100, OpeningMax: 1, OpenWait: time.Minute, OpeningGlobalMax: 2}, Deps{Logger: zerolog.Nop()})
		first, _ := l.AcquireOpening(t.Context(), "a")
		second, _ := l.AcquireOpening(t.Context(), "b")
		var third func()
		go func() { // waits for the slot of the same key, which the refusal below must free
			time.Sleep(time.Second)
			third, _ = l.AcquireOpening(t.Context(), "c")
		}()
		start := time.Now()
		if _, ok := l.AcquireOpening(t.Context(), "c"); ok || time.Since(start) != time.Minute {
			t.Fatalf("third: admitted = %v after %v; want a refusal after a minute", ok, time.Since(start))
		}
		synctest.Wait()
		first()
		first() // harmless
		synctest.Wait()
		if third == nil {
			t.Fatal("the third still waits")
		}
		second()
		third()
		if len(l.openingSem) != 0 || len(l.opening) != 0 {
			t.Errorf("%d slots and %d keys kept", len(l.openingSem), len(l.opening))
		}
	})
}

// docs/operations.md promises these numbers.
func TestDefaults(t *testing.T) {
	want := Config{GlobalConcurrent: 50000, PerUserConcurrentMax: 100, OpeningMax: 10, OpenWait: 10 * time.Second, OpeningGlobalMax: 200}
	if got := Defaults(); got != want {
		t.Errorf("Defaults = %+v; want %+v", got, want)
	}
}
