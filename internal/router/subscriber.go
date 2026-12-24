package router

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync/atomic"

	"github.com/jackc/pglogrepl"

	"github.com/walera/walera/internal/wal"
)

type Kind string

const (
	KindExact Kind = "exact"

	KindWildcard Kind = "wildcard"
)

// Filter reduces a change to what the subscriber may see; drop hides it.
type Filter func(c wal.Change) (out wal.Change, drop bool)

// Grant is what a subscriber may see. Subscribers whose grants have equal keys
// share frames, filtered by the grant of any one of them, so equal keys must mean
// equal filters. Filter may hide a change or remove its columns, but never alter
// the schema, table or primary key: the router looks for the subscriber's own row
// among the filtered changes.
type Grant interface {
	Key() string
	Filter(c wal.Change) (out wal.Change, drop bool)
}

const (
	statePending int32 = iota // no grant yet: matching transactions are noted, not kept
	stateMissed               // a matching transaction passed while pending
	stateLive
)

type SubscriberConfig struct {
	ID string

	Kind Kind

	Schema string

	Table string

	PK string

	StartLSN pglogrepl.LSN

	// Send queues a frame for the client. It must not block; false means the
	// client is too slow.
	Send func(frame []byte) bool
}

// dropReason is the context's cancellation cause; the first one wins.
type dropReason string

func (r dropReason) Error() string { return string(r) }

type Subscriber struct {
	id       string
	kind     Kind
	schema   string
	table    string
	pk       string
	startLSN pglogrepl.LSN
	send     func(frame []byte) bool

	ctx    context.Context
	cancel context.CancelCauseFunc

	state atomic.Int32
	// Written once, before state becomes stateLive.
	grantKey string
	filter   Filter
}

func NewSubscriber(cfg SubscriberConfig) *Subscriber {
	id := cfg.ID
	if id == "" {
		var buf [16]byte
		if _, err := rand.Read(buf[:]); err != nil {
			panic("router: crypto/rand.Read failed: " + err.Error())
		}
		id = hex.EncodeToString(buf[:])
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Subscriber{
		id:       id,
		kind:     cfg.Kind,
		schema:   cfg.Schema,
		table:    cfg.Table,
		pk:       cfg.PK,
		startLSN: cfg.StartLSN,
		send:     cfg.Send,
		ctx:      ctx,
		cancel:   cancel,
	}
}

// Activate installs the grant and starts delivery. It returns false when a
// matching transaction passed before the call: a snapshot read earlier may be stale.
func (s *Subscriber) Activate(g Grant) (clean bool) {
	s.grantKey, s.filter = g.Key(), g.Filter
	return s.state.Swap(stateLive) == statePending
}

// admit reports whether a matching transaction may be delivered, and records
// it as missed when the grant is not in yet. One racing with Activate may be
// both delivered and reported as missed, but never lost.
func (s *Subscriber) admit() bool {
	s.state.CompareAndSwap(statePending, stateMissed)
	return s.state.Load() == stateLive
}

// Context is done once the subscriber is dropped.
func (s *Subscriber) Context() context.Context { return s.ctx }

func (s *Subscriber) ID() string { return s.id }

func (s *Subscriber) Kind() Kind { return s.kind }

func (s *Subscriber) KindString() string { return string(s.kind) }

func (s *Subscriber) Schema() string { return s.schema }

func (s *Subscriber) Table() string { return s.table }

func (s *Subscriber) PK() string { return s.pk }

func (s *Subscriber) StartLSN() pglogrepl.LSN { return s.startLSN }

func (s *Subscriber) Send(frame []byte) bool { return s.send(frame) }

func (s *Subscriber) Done() <-chan struct{} { return s.ctx.Done() }

func (s *Subscriber) Drop(reason string) { s.cancel(dropReason(reason)) }

// Reason is empty until the subscriber is dropped.
func (s *Subscriber) Reason() string {
	r, _ := context.Cause(s.ctx).(dropReason)
	return string(r)
}
