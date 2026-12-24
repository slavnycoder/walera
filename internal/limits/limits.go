package limits

import (
	"context"
	"sync"
)

type Limits struct {
	cfg Config

	globalSem  chan struct{}
	openingSem chan struct{}

	mu      sync.Mutex
	perUser map[string]int      // no zero entries
	opening map[string]*opening // no idle entries: clients choose the keys
}

// opening tracks the streams being opened with one set of credentials.
type opening struct {
	slots    chan struct{}
	requests int // holding a slot or waiting for one
}

func New(cfg Config) *Limits {
	return &Limits{
		cfg:        cfg,
		globalSem:  make(chan struct{}, cfg.GlobalConcurrent),
		openingSem: make(chan struct{}, cfg.OpeningGlobalMax),
		perUser:    make(map[string]int),
		opening:    make(map[string]*opening),
	}
}

func (l *Limits) AcquireGlobal() bool {
	select {
	case l.globalSem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (l *Limits) ReleaseGlobal() { <-l.globalSem }

func (l *Limits) AcquirePerUser(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.perUser[key]
	if n >= l.cfg.PerUserConcurrentMax {
		return false
	}
	l.perUser[key] = n + 1
	return true
}

func (l *Limits) ReleasePerUser(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.perUser[key]--; l.perUser[key] == 0 {
		delete(l.perUser, key)
	}
}

// AcquireOpening waits for one of the key's OpeningMax slots, then for one of the
// OpeningGlobalMax. It refuses at once when PerUserConcurrentMax requests of the
// key already hold or await one, and otherwise after OpenWait in all or when ctx
// is done. The key must never be logged.
func (l *Limits) AcquireOpening(ctx context.Context, key string) (release func(), ok bool) {
	l.mu.Lock()
	o := l.opening[key]
	if o == nil {
		o = &opening{slots: make(chan struct{}, l.cfg.OpeningMax)}
		l.opening[key] = o
	}
	if o.requests >= l.cfg.PerUserConcurrentMax {
		l.mu.Unlock()
		return nil, false
	}
	o.requests++
	l.mu.Unlock()

	leave := func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if o.requests--; o.requests == 0 {
			delete(l.opening, key)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, l.cfg.OpenWait)
	defer cancel()
	select {
	case o.slots <- struct{}{}:
	case <-ctx.Done():
		leave()
		return nil, false
	}
	// Second, so that one key never waits here with more than its own slots.
	select {
	case l.openingSem <- struct{}{}:
	case <-ctx.Done():
		<-o.slots
		leave()
		return nil, false
	}
	return sync.OnceFunc(func() {
		<-l.openingSem
		<-o.slots
		leave()
	}), true
}
