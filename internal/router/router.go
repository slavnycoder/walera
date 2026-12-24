package router

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/wal"
)

type Broadcaster struct {
	cfg      Config
	log      zerolog.Logger
	metrics  *metrics.Registry
	encode   func(tx wal.Tx) (frame []byte, tooLarge bool)
	exact    *index
	wildcard *index
	closed   atomic.Bool
}

type Deps struct {
	Logger zerolog.Logger

	Metrics *metrics.Registry

	// Encode makes the frame of a filtered transaction.
	Encode func(tx wal.Tx) (frame []byte, tooLarge bool)
}

func New(cfg Config, deps Deps) *Broadcaster {
	return &Broadcaster{
		cfg:      cfg,
		log:      deps.Logger,
		metrics:  deps.Metrics,
		encode:   deps.Encode,
		exact:    newIndex(),
		wildcard: newIndex(),
	}
}

func (b *Broadcaster) indexOf(sub *Subscriber) *index {
	if sub.Kind == KindWildcard {
		return b.wildcard
	}
	return b.exact
}

func (b *Broadcaster) Register(sub *Subscriber) {
	key := subChannelKey(sub)
	b.indexOf(sub).Add(key, sub)
	b.metrics.SubscribersActive(string(sub.Kind)).Inc()
	b.log.Debug().
		Str("subscriber_id", sub.ID).
		Str("kind", string(sub.Kind)).
		Str("channel", key).
		Str("start_lsn", sub.StartLSN.String()).
		Msg("subscriber registered")
	// Add before checking closed: either Shutdown's snapshot sees sub or we see closed.
	if b.closed.Load() {
		sub.Drop("shutdown")
	}
}

func (b *Broadcaster) Deregister(sub *Subscriber) {
	key := subChannelKey(sub)
	b.indexOf(sub).Remove(key, sub)
	b.metrics.SubscribersActive(string(sub.Kind)).Dec()
	b.log.Debug().
		Str("subscriber_id", sub.ID).
		Str("kind", string(sub.Kind)).
		Str("channel", key).
		Str("reason", sub.Reason()).
		Msg("subscriber deregistered")
}

func (b *Broadcaster) Ingest(ctx context.Context, txCh <-chan wal.Tx) error {
	for {
		select {
		case tx, ok := <-txCh:
			if !ok {
				return nil
			}
			b.routeTx(tx)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (b *Broadcaster) routeTx(tx wal.Tx) {
	// A set: many changes may match one subscriber.
	eligible := make(map[*Subscriber]struct{}, 8)
	add := func(subs []*Subscriber) {
		for _, sub := range subs {
			eligible[sub] = struct{}{}
		}
	}
	// A row or a table with subscribers is looked up once: they may be many.
	watched := make(map[string]struct{}, 1)
	roots := make(map[tableName]*tableRoots, 1)
	var tables []string // of roots, in one order for all grants
	for _, ch := range tx.Changes {
		key := ch.Key()
		if _, done := watched[key]; !done {
			if subs := b.exact.Lookup(key); len(subs) > 0 {
				watched[key] = struct{}{}
				add(subs)
			}
		}
		table := tableName{ch.Schema, ch.Table}
		if r := roots[table]; r == nil {
			roots[table] = &tableRoots{first: ch.PK}
			tables = append(tables, ch.Table)
			add(b.wildcard.Lookup(ch.WildcardKey()))
		} else if r.first != ch.PK {
			r.several = true
		}
	}

	keys := make(map[Grant]string, 1) // most often many subscribers have the same one

	groups := make(map[frameKey][]*Subscriber, 1)
	for sub := range eligible {
		several := false
		if sub.Kind == KindExact {
			r := roots[tableName{sub.Schema, sub.Table}]
			several = r != nil && r.several
		}
		if b.accepts(tx, sub, several) {
			grant, ok := keys[sub.grant]
			if !ok {
				grant = sub.grant.KeyFor(tables)
				keys[sub.grant] = grant
			}
			key := frameKey{sub.Schema, grant}
			groups[key] = append(groups[key], sub)
		}
	}
	// One frame at a time: its copy of a large transaction is garbage before
	// the next one is made.
	for _, subs := range groups {
		b.serveGrant(tx, subs)
	}
}

func subChannelKey(sub *Subscriber) string {
	key := sub.Schema + "." + sub.Table
	if sub.Kind == KindExact {
		key += ":" + sub.PK
	}
	return key
}

type tableName struct{ schema, table string }

// tableRoots tells whether a transaction changed more than one row of a table.
type tableRoots struct {
	first   string
	several bool
}

// anchor is what a subscriber of one schema watches: a row, or a whole table (no pk).
type anchor struct {
	kind      Kind
	table, pk string
}

// frameKey groups subscribers for whom a transaction is filtered alike; grant is
// the key for its tables.
type frameKey struct{ schema, grant string }

// accepts makes the checks that need no filtering, and drops the subscriber on
// a multi_root transaction. severalRoots is about an exact subscriber's own table.
func (b *Broadcaster) accepts(tx wal.Tx, sub *Subscriber, severalRoots bool) bool {
	if tx.CommitLSN <= sub.StartLSN {
		return false
	}
	// Dropped but not yet deregistered: skip, or it logs multi_root for every transaction with two roots.
	if sub.Context().Err() != nil {
		return false
	}

	if !sub.admit() {
		return false
	}

	// Wildcard subscribers may see every row; the guard only stops an exact
	// subscriber from receiving another root's rows and children. Its own row is
	// in the transaction, so any other key is a second root.
	if severalRoots {
		b.drop(sub, tx, "multi_root").Msg("subscriber dropped: multi_root (writer-side discipline violation)")
		return false
	}
	return true
}

// drop returns the warning for the caller to finish.
func (b *Broadcaster) drop(sub *Subscriber, tx wal.Tx, reason string) *zerolog.Event {
	sub.Drop(reason)
	return b.log.Warn().
		Str("subscriber_id", sub.ID).
		Str("channel", subChannelKey(sub)).
		Str("reason", reason).
		Str("commit_lsn", tx.CommitLSN.String())
}

// serveGrant sends the transaction to subscribers with the same frameKey: they
// share one frame, read-only, but each is checked and dropped on its own.
func (b *Broadcaster) serveGrant(tx wal.Tx, subs []*Subscriber) {
	visible := make(map[anchor]bool, 1) // did a change of the subscriber's own row or table survive the filter?
	var last anchor                     // most often all subscribers have the same one
	for _, sub := range subs {
		if a := (anchor{sub.Kind, sub.Table, sub.PK}); a != last {
			visible[a], last = false, a
		}
	}
	unseen := len(visible)

	var changes []wal.Change
	var tooMany, undecoded bool
	for _, raw := range tx.Changes {
		if raw.Schema != subs[0].Schema {
			continue
		}
		ch, drop := subs[0].grant.Filter(raw)
		if drop {
			continue
		}
		for _, a := range [2]anchor{{KindExact, ch.Table, ch.PK}, {KindWildcard, ch.Table, ""}} {
			if seen, watched := visible[a]; watched && !seen {
				visible[a] = true
				unseen--
			}
		}
		undecoded = undecoded || ch.Undecoded
		// The cap counts what is left after the filter: a narrow grant may well
		// fit a large transaction. Over it there is no frame, so nothing is
		// kept; the rest only tells who was to get one.
		if tooMany = tooMany || len(changes) == b.cfg.MaxChangesPerTx; !tooMany {
			changes = append(changes, ch)
			continue
		}
		changes = nil
		if unseen == 0 {
			break
		}
	}
	tx.Changes = changes

	// Only for a frame that somebody receives.
	encode := sync.OnceValues(func() (frame []byte, tooLarge bool) { return b.encode(tx) })
	due := visible[last]
	for _, sub := range subs {
		// It may have been dropped since accepts.
		if sub.Context().Err() != nil {
			continue
		}
		if a := (anchor{sub.Kind, sub.Table, sub.PK}); a != last {
			due, last = visible[a], a
		}
		if !due {
			continue // silent drop — no Drop()
		}
		// Before undecoded: over the cap the loop above may stop early, and where
		// it does depends on the other subscribers.
		if tooMany {
			b.drop(sub, tx, "tx_too_large").
				Int("limit", b.cfg.MaxChangesPerTx).
				Msg("subscriber dropped: tx_too_large")
			continue
		}
		if undecoded {
			b.drop(sub, tx, "replication_gap").Msg("subscriber dropped: replication_gap (a change could not be decoded)")
			continue
		}
		frame, tooLarge := encode()
		if tooLarge {
			b.drop(sub, tx, "tx_too_large").
				Int("matched_changes", len(changes)).
				Msg("subscriber dropped: tx_too_large (payload cap)")
			continue
		}
		if !sub.Send(frame) {
			b.drop(sub, tx, "slow_consumer").Msg("subscriber dropped: slow_consumer")
		}
	}
}

// DropAll ends every current stream with reason and returns their number.
func (b *Broadcaster) DropAll(reason string) int {
	subs := append(b.exact.Snapshot(), b.wildcard.Snapshot()...)
	for _, s := range subs {
		s.Drop(reason)
	}
	return len(subs)
}

// Shutdown drops every subscriber with "shutdown"; Register drops any that
// arrive later. Handlers write the shutdown frame and exit on their own.
func (b *Broadcaster) Shutdown() {
	b.closed.Store(true)
	b.log.Info().
		Int("subscribers", b.DropAll("shutdown")).
		Msg("broadcaster shutdown: subscribers dropped")
}
