package limits

import (
	"sync"

	"github.com/rs/zerolog"
)

type Limits struct {
	cfg Config
	log zerolog.Logger

	globalSem chan struct{}

	mu      sync.Mutex
	perUser map[string]int64 // no zero entries: clients choose some of the keys
}

type Deps struct {
	Logger zerolog.Logger
}

func New(cfg Config, deps Deps) *Limits {
	return &Limits{
		cfg:       cfg,
		log:       deps.Logger,
		globalSem: make(chan struct{}, cfg.GlobalConcurrent),
		perUser:   make(map[string]int64),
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

func (l *Limits) AcquirePerUser(key string) (bool, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.perUser[key]
	if n >= int64(l.cfg.PerUserConcurrentMax) {
		return false, n
	}
	l.perUser[key] = n + 1
	return true, n + 1
}

// ReleasePerUser never logs the key: it may be derived from credentials.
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
