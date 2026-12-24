package router

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/wal"
)

type encoderIface interface {
	Encode(tx wal.Tx) (frame []byte, tooLarge bool)
}

type Broadcaster struct {
	cfg      Config
	log      zerolog.Logger
	metrics  *metrics.Registry
	enc      encoderIface
	exact    *index
	wildcard *index
	closed   atomic.Bool
}

type Deps struct {
	Logger zerolog.Logger

	Metrics *metrics.Registry

	Encoder encoderIface
}

func validateDeps(d Deps) {
	if d.Metrics == nil {
		panic("router.New: Deps.Metrics is required")
	}
	if d.Encoder == nil {
		panic("router.New: Deps.Encoder is required")
	}
}

func New(cfg Config, deps Deps) *Broadcaster {
	validateDeps(deps)
	return &Broadcaster{
		cfg:      cfg,
		log:      deps.Logger,
		metrics:  deps.Metrics,
		enc:      deps.Encoder,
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
	tables := make(map[string]struct{}, 1) // each looked up once: it may have many subscribers
	for _, ch := range tx.Changes {
		for _, sub := range b.exact.Lookup(ch.Key()) {
			eligible[sub] = struct{}{}
		}
		tables[ch.WildcardKey()] = struct{}{}
	}
	for table := range tables {
		for _, sub := range b.wildcard.Lookup(table) {
			eligible[sub] = struct{}{}
		}
	}

	groups := make(map[frameKey][]*Subscriber, 1)
	for sub := range eligible {
		if b.accepts(tx, sub) {
			key := frameKey{sub.Schema, sub.grantKey}
			groups[key] = append(groups[key], sub)
		}
	}
	// One grant at a time: its copy of a large transaction is garbage before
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

func matchesAnchor(sub *Subscriber, ch wal.Change) bool {
	return ch.Schema == sub.Schema && ch.Table == sub.Table && (sub.Kind == KindWildcard || ch.PK == sub.PK)
}

// frameKey groups subscribers for whom a transaction is filtered alike.
type frameKey struct{ schema, grant string }

// accepts makes the checks that need no filtering, and drops the subscriber on
// a multi_root transaction.
func (b *Broadcaster) accepts(tx wal.Tx, sub *Subscriber) bool {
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
	if sub.Kind == KindExact && slices.ContainsFunc(tx.Changes, func(ch wal.Change) bool {
		return ch.Schema == sub.Schema && ch.Table == sub.Table && ch.PK != sub.PK
	}) {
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
	var changes []wal.Change
	for _, raw := range tx.Changes {
		if raw.Schema != subs[0].Schema {
			continue
		}
		if ch, drop := subs[0].filter(raw); !drop {
			changes = append(changes, ch)
		}
	}
	tx.Changes = changes

	// Only for a frame that somebody receives.
	encode := sync.OnceValues(func() (frame []byte, tooLarge bool) { return b.enc.Encode(tx) })
	for _, sub := range subs {
		// It may have been dropped since accepts.
		if sub.Context().Err() != nil {
			continue
		}
		if !slices.ContainsFunc(changes, func(ch wal.Change) bool { return matchesAnchor(sub, ch) }) {
			continue // silent drop — no Drop()
		}
		if slices.ContainsFunc(changes, func(ch wal.Change) bool { return ch.Undecoded }) {
			b.drop(sub, tx, "replication_gap").Msg("subscriber dropped: replication_gap (a change could not be decoded)")
			continue
		}
		// Cap is post-filter, not pre-filter: pre-filter would falsely drop
		// narrow-whitelist subscribers on large txs.
		if len(changes) > b.cfg.MaxChangesPerTx {
			b.drop(sub, tx, "tx_too_large").
				Int("filtered_count", len(changes)).
				Int("limit", b.cfg.MaxChangesPerTx).
				Msg("subscriber dropped: tx_too_large")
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
