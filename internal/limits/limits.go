package limits

import (
	"context"
	"sync"

	"github.com/rs/zerolog"
)

type Limits struct {
	cfg Config
	log zerolog.Logger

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

type Deps struct {
	Logger zerolog.Logger
}

func New(cfg Config, deps Deps) *Limits {
	return &Limits{
		cfg:        cfg,
		log:        deps.Logger,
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

func (l *Limits) ReleaseGlobal() {
	select {
	case <-l.globalSem:
	default:
		l.log.Warn().Msg("limits: ReleaseGlobal without prior Acquire")
	}
}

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
	switch n := l.perUser[key]; n {
	case 0:
		l.log.Warn().Msg("limits: ReleasePerUser without prior Acquire")
	case 1:
		delete(l.perUser, key)
	default:
		l.perUser[key] = n - 1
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
