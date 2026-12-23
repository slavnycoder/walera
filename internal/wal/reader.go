package wal

import (
	"context"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"os"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/config"
)

type replConn interface {
	ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error)

	SendACK(ctx context.Context, ssu pglogrepl.StandbyStatusUpdate) error
}

type pgConnAdapter struct {
	conn *pgconn.PgConn
}

func (a *pgConnAdapter) ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	return a.conn.ReceiveMessage(ctx)
}

// standbyWriteTimeout bounds a standby update write: pglogrepl ignores ctx, so
// a stuck socket would otherwise block the reader (and shutdown) forever.
var standbyWriteTimeout = 5 * time.Second // below the 10 s shutdown cap

func (a *pgConnAdapter) SendACK(ctx context.Context, ssu pglogrepl.StandbyStatusUpdate) error {
	nc := a.conn.Conn()
	_ = nc.SetWriteDeadline(time.Now().Add(standbyWriteTimeout))
	defer func() { _ = nc.SetWriteDeadline(time.Time{}) }()
	return pglogrepl.SendStandbyStatusUpdate(ctx, a.conn, ssu)
}

type Reader struct {
	cfg  Config
	log  zerolog.Logger
	txCh chan Tx

	replConn replConn

	standbyInterval time.Duration

	connected atomic.Bool

	// lsn is the last commit handed to the router, or where the slot starts.
	lsn atomic.Uint64

	// ackLSN is the position reported in standby updates. Unlike CurrentLSN it
	// also follows idle keepalives, so WAL from unpublished tables is released.
	// Owned by the runLoop goroutine.
	ackLSN pglogrepl.LSN

	rng *mathrand.Rand

	runOnceFn func(context.Context) error

	computeBackoffFn func(attempt int) time.Duration

	onSlotCreated func()
}

type Deps struct {
	Logger zerolog.Logger

	// OnSlotCreated runs on the reader goroutine after each new slot, before
	// streaming starts. Changes committed before it are not streamed, so
	// whoever was listening must start over.
	OnSlotCreated func()
}

func New(cfg Config, deps Deps) (*Reader, <-chan Tx) {
	txCh := make(chan Tx, 128)
	r := &Reader{
		cfg:  cfg,
		log:  deps.Logger,
		txCh: txCh,

		rng: mathrand.New(mathrand.NewPCG(uint64(time.Now().UnixNano()), uint64(os.Getpid()))), //nolint:gosec // G404: reconnect backoff jitter, not security-sensitive

		onSlotCreated: deps.OnSlotCreated,
	}
	r.runOnceFn = r.runOnce
	r.computeBackoffFn = r.computeBackoff
	return r, txCh
}

// Connected reports whether there is a slot, so that no change is missed.
func (r *Reader) Connected() bool {
	return r.connected.Load()
}

// CurrentLSN is where a new stream starts: later commits are still to come.
func (r *Reader) CurrentLSN() pglogrepl.LSN { return pglogrepl.LSN(r.lsn.Load()) }

func newReaderForTest(conn replConn, log zerolog.Logger) *Reader {
	txCh := make(chan Tx, 8)
	return &Reader{
		cfg:      Config{},
		log:      log,
		txCh:     txCh,
		replConn: conn,
		rng:      mathrand.New(mathrand.NewPCG(1, 2)), //nolint:gosec // G404: deterministic seed for test reproducibility, not security-sensitive
	}
}

func (r *Reader) Run(ctx context.Context) error {
	defer close(r.txCh)

	attempt := 0
	for {
		attemptStartedAt := time.Now()
		err := r.runOnceFn(ctx)

		if ctx.Err() != nil {
			r.log.Info().Msg("WAL reader: clean shutdown")
			return ctx.Err()
		}

		if r.cfg.Reconnect.ResetAfterSuccessDuration > 0 &&
			time.Since(attemptStartedAt) >= r.cfg.Reconnect.ResetAfterSuccessDuration {
			attempt = 0
		}

		backoff := r.computeBackoffFn(attempt)

		r.log.Warn().Err(err).
			Int("attempt", attempt).
			Dur("backoff", backoff).
			Msg("WAL reader: transient error; reconnecting")

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		}
		attempt++
	}
}

func (r *Reader) computeBackoff(attempt int) time.Duration {
	curve := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
	}
	idx := attempt
	if idx < 0 {
		idx = 0
	}
	if idx >= len(curve) {
		idx = len(curve) - 1
	}
	base := curve[idx]

	factor := 0.75 + r.rng.Float64()*0.5
	return time.Duration(float64(base) * factor)
}

// setupTimeout bounds what a silent network could hang before runLoop watches it:
// connecting (per address), the session settings and START_REPLICATION. Creating
// the slot is not bounded: it waits for open transactions.
var setupTimeout = 30 * time.Second

func (r *Reader) runOnce(ctx context.Context) error {

	defer r.connected.Store(false)

	cfg, err := pgconn.ParseConfig(r.cfg.ReplicationDSN)
	if err != nil {
		return fmt.Errorf("wal: replication connect: %w", config.ConnectError(err))
	}
	if cfg.ConnectTimeout == 0 || cfg.ConnectTimeout > setupTimeout {
		cfg.ConnectTimeout = setupTimeout
	}
	pgConn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("wal: replication connect: %w", config.ConnectError(err))
	}
	defer pgConn.Close(ctx) //nolint:errcheck

	encoding := "UTF8"
	// PostgreSQL cannot convert SQL_ASCII: a row that is not valid UTF-8 would end
	// the replication. Sent as it is, its bad bytes become U+FFFD in the JSON.
	if pgConn.ParameterStatus("server_encoding") == "SQL_ASCII" {
		encoding = "SQL_ASCII"
	}
	setCtx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	if _, err := pgConn.Exec(setCtx, sessionSettings+"SET client_encoding = '"+encoding+"'").ReadAll(); err != nil {
		return fmt.Errorf("wal: session settings: %w", err)
	}

	r.replConn = &pgConnAdapter{conn: pgConn}

	if err := r.startSlot(ctx, pgConn); err != nil {
		return err
	}
	return r.runLoop(ctx)
}

const defaultStandbyInterval = 5 * time.Second

// maxSilentIntervals standby intervals without one message mean that the
// connection is lost (60 s, as PostgreSQL's own wal_receiver_timeout). Every
// standby update asks for a reply, and TCP may never notice: a proxy in between
// keeps acknowledging. The longest silence of a healthy PostgreSQL was 39 s, in a
// transaction with 4000 CREATE TABLE and the wal_sender_timeout of sessionSettings.
const maxSilentIntervals = 12

func (r *Reader) standbyEvery() time.Duration {
	if r.standbyInterval > 0 {
		return r.standbyInterval
	}
	return defaultStandbyInterval
}

// runLoop is the only goroutine that touches replConn: PgConn is not safe for
// concurrent use, and a receive deadline firing breaks any in-flight write.
func (r *Reader) runLoop(ctx context.Context) error {

	txBld := newTxBuilder()
	r.ackLSN = 0 // per connection: a new temporary slot starts past any old position
	relCache := newRelationCache(r.cfg.Aliases)
	nextStandby := time.Now().Add(r.standbyEvery())
	silent := 0 // counts timeouts, not time: a long wait in deliver is not PostgreSQL's silence

	for {
		if !time.Now().Before(nextStandby) {
			r.sendStandby(ctx)
			nextStandby = time.Now().Add(r.standbyEvery())
		}

		receiveCtx, cancel := context.WithDeadline(ctx, nextStandby)
		rawMsg, err := r.replConn.ReceiveMessage(receiveCtx)
		cancel()

		if err != nil {
			if receiveTimedOut(ctx, err) {
				if silent++; silent == maxSilentIntervals {
					return errors.New("wal: PostgreSQL has not answered for too long; the connection counts as lost")
				}
				continue
			}

			txBld.Reset()
			return fmt.Errorf("wal: ReceiveMessage: %w", err)
		}
		silent = 0

		// After an ERROR the slot is gone, but the connection stays open.
		e, _ := rawMsg.(*pgproto3.ErrorResponse)
		// PostgreSQL 18+ only warns that the publication is missing, and skips changes.
		if n, ok := rawMsg.(*pgproto3.NoticeResponse); ok && n.SeverityUnlocalized == "WARNING" && n.Code == "55000" {
			e = (*pgproto3.ErrorResponse)(n)
		}
		if e != nil {
			// The error is logged, and the server's message can quote row data.
			return fmt.Errorf("wal: replication ended by the server (SQLSTATE %s); see the PostgreSQL log", e.Code)
		}

		cd, ok := rawMsg.(*pgproto3.CopyData)
		if !ok {
			continue
		}

		if len(cd.Data) == 0 {
			continue
		}

		switch cd.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(cd.Data[1:])
			if err != nil {
				r.log.Warn().Err(err).Msg("parse PrimaryKeepaliveMessage failed")
				continue
			}
			// ServerWALEnd is what the walsender has sent; with no tx open
			// everything up to it has been fully seen.
			if !txBld.InTx() {
				r.advanceAck(pkm.ServerWALEnd)
			}
			if handleKeepaliveMsg(pkm, r.sendStandby) {
				nextStandby = time.Now().Add(r.standbyEvery())
			}

		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(cd.Data[1:])
			if err != nil {
				r.log.Warn().Err(err).Msg("parse XLogData failed")
				continue
			}
			if err := r.processWALMessage(ctx, xld.WALData, txBld, relCache); err != nil {
				txBld.Reset()
				return fmt.Errorf("wal: processWALMessage: %w", err)
			}
		}
	}
}

// receiveTimedOut is true when our own standby deadline fired; the connection
// is still usable then, unlike shutdown or a broken socket.
func receiveTimedOut(ctx context.Context, err error) bool {
	return ctx.Err() == nil && (pgconn.Timeout(err) || errors.Is(err, context.DeadlineExceeded))
}

func (r *Reader) advanceAck(lsn pglogrepl.LSN) {
	if lsn > r.ackLSN {
		r.ackLSN = lsn
	}
}

func (r *Reader) sendStandby(ctx context.Context) {
	err := r.replConn.SendACK(ctx, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: r.ackLSN,
		WALFlushPosition: r.ackLSN,
		WALApplyPosition: r.ackLSN,
		ClientTime:       time.Now(),
		ReplyRequested:   true,
	})
	if err == nil {
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		r.log.Debug().Err(err).Msg("standby status update cancelled (shutdown/reconnect)")
		return
	}
	r.log.Warn().Err(err).Msg("standby status update failed")
}

// deliver hands a committed tx to the router. While the router is busy the
// reader still owes Postgres standby updates, so they go out from here (same
// goroutine; the connection keeps a single owner).
func (r *Reader) deliver(ctx context.Context, tx Tx) error {
	t := time.NewTicker(r.standbyEvery())
	defer t.Stop()
	for {
		select {
		case r.txCh <- tx:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			r.sendStandby(ctx)
		}
	}
}

// dropQueued empties the queue. After a failover the new server's positions can
// be lower, and transactions of the old one would pass as new changes. Whoever
// waited for them is dropped with the new slot.
func (r *Reader) dropQueued() {
	for {
		select {
		case <-r.txCh:
		default:
			return
		}
	}
}

func handleKeepaliveMsg(pkm pglogrepl.PrimaryKeepaliveMessage, sendStandby func(context.Context)) bool {
	if pkm.ReplyRequested {
		sendStandby(context.Background())
		return true
	}
	return false
}

func (r *Reader) processWALMessage(ctx context.Context, walData []byte, txBld *txBuilder, relCache *relationCache) error {
	if len(walData) == 0 {
		r.log.Warn().Msg("processWALMessage: empty WAL data; skipping")
		return nil
	}
	msg, err := pglogrepl.Parse(walData)
	if err != nil {
		r.log.Warn().Err(err).Msg("pglogrepl.Parse failed; skipping WAL message")
		return nil
	}

	switch m := msg.(type) {
	case *pglogrepl.BeginMessage:
		txBld.HandleBegin(m)

	case *pglogrepl.RelationMessage:
		if err := txBld.HandleRelation(m, relCache); err != nil {
			ev, msg := r.log.Warn(), "relation skipped: PK constraint not met"
			if errors.Is(err, errNameTaken) {
				ev, msg = r.log.Error(), "relation skipped: its name is the alias of another table"
			}
			ev.Err(err).Str("table", m.Namespace+"."+m.RelationName).Msg(msg)
		}

	case *pglogrepl.InsertMessage:
		if err := txBld.HandleInsert(m, relCache); err != nil {
			r.log.Warn().Err(err).Msg("HandleInsert error; change skipped")
		}

	case *pglogrepl.UpdateMessage:
		if err := txBld.HandleUpdate(m, relCache); err != nil {
			r.log.Warn().Err(err).Msg("HandleUpdate error; change skipped")
		}

	case *pglogrepl.DeleteMessage:
		if err := txBld.HandleDelete(m, relCache); err != nil {
			r.log.Warn().Err(err).Msg("HandleDelete error; change skipped")
		}

	case *pglogrepl.CommitMessage:
		tx := txBld.HandleCommit(m)
		if tx != nil {
			r.lsn.Store(uint64(m.CommitLSN))
			r.advanceAck(m.CommitLSN)
			if err := r.deliver(ctx, *tx); err != nil {
				return err
			}
		}

	case *pglogrepl.TypeMessage:

		r.log.Debug().Msg("TypeMessage received; ignored")

	case *pglogrepl.OriginMessage:

		r.log.Debug().Msg("OriginMessage received; ignored")

	case *pglogrepl.TruncateMessage:

		r.log.Debug().Int("relation_count", len(m.RelationIDs)).Msg("TruncateMessage received; ignored")

	default:
		r.log.Debug().Str("type", fmt.Sprintf("%T", msg)).Msg("unhandled WAL message type")
	}

	return nil
}
