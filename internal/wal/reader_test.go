package wal

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/rs/zerolog"
)

type fakeReplConn struct {
	mu       sync.Mutex
	messages []pgproto3.BackendMessage
	msgIdx   int
	ackCalls []pglogrepl.StandbyStatusUpdate
	ackMu    sync.Mutex

	errAfterIdx int
	errOnErr    error

	sendACKErr error

	repeat pgproto3.BackendMessage

	recvInFlight atomic.Int32
	ackInFlight  atomic.Int32
	violations   atomic.Int32
}

func newFakeConn(msgs []pgproto3.BackendMessage) *fakeReplConn {
	return &fakeReplConn{
		messages:    msgs,
		errAfterIdx: -1,
	}
}

func newFakeConnWithError(msgs []pgproto3.BackendMessage, afterIdx int, err error) *fakeReplConn {
	fc := newFakeConn(msgs)
	fc.errAfterIdx = afterIdx
	fc.errOnErr = err
	return fc
}

func newReaderForTest(conn replConn, log zerolog.Logger) *Reader {
	return &Reader{log: log, txCh: make(chan Tx, 8), replConn: conn}
}

func (f *fakeReplConn) ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	f.recvInFlight.Add(1)
	defer f.recvInFlight.Add(-1)
	if f.ackInFlight.Load() > 0 {
		f.violations.Add(1)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.repeat != nil {
		time.Sleep(100 * time.Millisecond)
		return f.repeat, ctx.Err()
	}

	if f.errAfterIdx >= 0 && f.msgIdx >= f.errAfterIdx {
		return nil, f.errOnErr
	}

	if f.msgIdx >= len(f.messages) {

		f.mu.Unlock()
		<-ctx.Done()
		f.mu.Lock()
		return nil, ctx.Err()
	}

	msg := f.messages[f.msgIdx]
	f.msgIdx++
	return msg, nil
}

func (f *fakeReplConn) SendACK(_ context.Context, ssu pglogrepl.StandbyStatusUpdate) error {
	f.ackInFlight.Add(1)
	defer f.ackInFlight.Add(-1)
	if f.recvInFlight.Load() > 0 {
		f.violations.Add(1)
	}
	f.ackMu.Lock()
	defer f.ackMu.Unlock()
	f.ackCalls = append(f.ackCalls, ssu)
	return f.sendACKErr
}

func (f *fakeReplConn) AckCalls() []pglogrepl.StandbyStatusUpdate {
	f.ackMu.Lock()
	defer f.ackMu.Unlock()
	result := make([]pglogrepl.StandbyStatusUpdate, len(f.ackCalls))
	copy(result, f.ackCalls)
	return result
}

func buildKeepaliveMsg(replyRequested bool) *pgproto3.CopyData {

	data := make([]byte, 18)
	data[0] = pglogrepl.PrimaryKeepaliveMessageByteID

	if replyRequested {
		data[17] = 1
	}
	return &pgproto3.CopyData{Data: data}
}

func buildKeepaliveAt(walEnd uint64, replyRequested bool) *pgproto3.CopyData {
	m := buildKeepaliveMsg(replyRequested)
	binary.BigEndian.PutUint64(m.Data[1:9], walEnd)
	return m
}

func buildXLogData(walData []byte) *pgproto3.CopyData {

	data := make([]byte, 25+len(walData))
	data[0] = pglogrepl.XLogDataByteID
	copy(data[25:], walData)
	return &pgproto3.CopyData{Data: data}
}

func encodeBeginMsg(xid uint32, finalLSN uint64) []byte {
	b := binary.BigEndian.AppendUint64([]byte{'B'}, finalLSN)
	b = append(b, make([]byte, 8)...) // commit time
	return binary.BigEndian.AppendUint32(b, xid)
}

func encodeCommitMsg(commitLSN uint64) []byte {
	b := binary.BigEndian.AppendUint64([]byte{'C', 0}, commitLSN)
	b = binary.BigEndian.AppendUint64(b, commitLSN) // end of the transaction
	return append(b, make([]byte, 8)...)            // commit time
}

func encodeRelationMsg(relID uint32, schema, table string, columns []testColumn) []byte {

	var buf []byte
	buf = append(buf, 'R')
	buf = binary.BigEndian.AppendUint32(buf, relID)
	buf = append(buf, []byte(schema)...)
	buf = append(buf, 0)
	buf = append(buf, []byte(table)...)
	buf = append(buf, 0)
	buf = append(buf, 'd')
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(columns)))
	for _, col := range columns {
		buf = append(buf, col.flags)
		buf = append(buf, []byte(col.name)...)
		buf = append(buf, 0)
		buf = binary.BigEndian.AppendUint32(buf, col.dataType)
		buf = binary.BigEndian.AppendUint32(buf, math.MaxUint32)
	}
	return buf
}

func encodeInsertMsg(relID uint32, values []string) []byte {
	var buf []byte
	buf = append(buf, 'I')
	buf = binary.BigEndian.AppendUint32(buf, relID)
	buf = append(buf, 'N')
	buf = append(buf, encodeTupleData(values)...)
	return buf
}

func encodeTupleData(values []string) []byte {
	var buf []byte
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(values)))
	for _, v := range values {
		buf = append(buf, 't')
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(v)))
		buf = append(buf, []byte(v)...)
	}
	return buf
}

type testColumn struct {
	flags    uint8
	name     string
	dataType uint32
}

func TestRunResetsTxBufferOnErrorReturn(t *testing.T) {

	relWAL := encodeRelationMsg(42, "public", "events", []testColumn{
		{flags: 0x01, name: "id", dataType: pgtype.Int4OID},
		{flags: 0x00, name: "payload", dataType: pgtype.TextOID},
	})
	insWAL := encodeInsertMsg(42, []string{"1", "hello"})

	sentinelErr := errors.New("simulated connection error")

	msgs1 := []pgproto3.BackendMessage{
		buildXLogData(encodeBeginMsg(101, 1000)),
		buildXLogData(relWAL),
		buildXLogData(insWAL),
	}
	fc1 := newFakeConnWithError(msgs1, len(msgs1), sentinelErr)

	logger := zerolog.Nop()
	r := newReaderForTest(fc1, logger)

	ctx := context.Background()
	err1 := r.runLoop(ctx)
	if err1 == nil {
		t.Fatal("expected first runLoop to return error, got nil")
	}
	if !errors.Is(err1, sentinelErr) {
		t.Errorf("expected sentinelErr, got %v", err1)
	}

	select {
	case tx := <-r.txCh:
		t.Errorf("unexpected Tx on txCh after aborted run: ID=%d", tx.ID)
	default:

	}

	commitWAL := encodeCommitMsg(1001)
	msgs2 := []pgproto3.BackendMessage{
		buildXLogData(commitWAL), // must not commit what the first run left open
		buildXLogData(encodeBeginMsg(202, 2000)),
		buildXLogData(relWAL),
		buildXLogData(insWAL),
		buildXLogData(commitWAL),
	}
	fc2 := newFakeConn(msgs2)
	r.replConn = fc2

	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- r.runLoop(ctx2)
	}()

	var gotTx *Tx
	select {
	case tx := <-r.txCh:
		gotTx = &tx
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for Tx from second run")
	}
	cancel2()
	<-runErrCh

	if gotTx.ID != 202 {
		t.Errorf("expected Tx.ID=202, got %d", gotTx.ID)
	}
	if len(gotTx.Changes) != 1 {
		t.Errorf("expected 1 change in second Tx, got %d", len(gotTx.Changes))
	}
}

func TestProcessWALMessageTruncateAndIgnored(t *testing.T) {
	logger := zerolog.Nop()
	fc := newFakeConn(nil)
	r := newReaderForTest(fc, logger)
	ctx := context.Background()
	txBld := &txBuilder{}
	relCache := newRelationCache(nil)

	truncWAL := encodeTruncateMsg([]uint32{42})
	err := r.processWALMessage(ctx, truncWAL, txBld, relCache)
	if err != nil {
		t.Errorf("TruncateMessage should not error: %v", err)
	}

	typeWAL := encodeTypeMsg()
	err = r.processWALMessage(ctx, typeWAL, txBld, relCache)
	if err != nil {
		t.Errorf("TypeMessage should not error: %v", err)
	}

	origWAL := encodeOriginMsg()
	err = r.processWALMessage(ctx, origWAL, txBld, relCache)
	if err != nil {
		t.Errorf("OriginMessage should not error: %v", err)
	}

	if err := r.processWALMessage(ctx, []byte{'Z', 0, 0, 0, 0}, txBld, relCache); err != nil {
		t.Errorf("a message that does not parse should not error: %v", err)
	}
}

// The connection stays open after these messages, so nothing else would tell that
// changes are being lost. The error is logged, and the server's text can quote row data.
func TestRunLoopEndsOnServerError(t *testing.T) {
	t.Parallel()
	notice := func(severity, code string) *pgproto3.NoticeResponse {
		return &pgproto3.NoticeResponse{SeverityUnlocalized: severity, Code: code, Message: "row data", Detail: "row data", Where: "row data"}
	}
	const ignored = "wal: ReceiveMessage: context deadline exceeded"
	for name, tc := range map[string]struct {
		msg  pgproto3.BackendMessage
		want string
	}{
		"error":               {(*pgproto3.ErrorResponse)(notice("ERROR", "22P02")), "wal: replication ended by the server (SQLSTATE 22P02); see the PostgreSQL log"},
		"publication skipped": {notice("WARNING", "55000"), "wal: replication ended by the server (SQLSTATE 55000); see the PostgreSQL log"},
		"other warning":       {notice("WARNING", "01000"), ignored},
		"other severity":      {notice("NOTICE", "55000"), ignored},
		"not CopyData":        {&pgproto3.NotificationResponse{}, ignored},
		"empty CopyData":      {&pgproto3.CopyData{}, ignored},
		"broken XLogData":     {&pgproto3.CopyData{Data: []byte{pglogrepl.XLogDataByteID, 0, 1}}, ignored},
		"broken keepalive":    {&pgproto3.CopyData{Data: []byte{pglogrepl.PrimaryKeepaliveMessageByteID, 0, 1}}, ignored},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			err := newReaderForTest(newFakeConn([]pgproto3.BackendMessage{tc.msg}), zerolog.Nop()).runLoop(ctx)
			if err == nil || err.Error() != tc.want {
				t.Errorf("runLoop = %v; want %s", err, tc.want)
			}
		})
	}
}

func encodeUpdateMsg(relID uint32, values []string) []byte {
	var buf []byte
	buf = append(buf, 'U')
	buf = binary.BigEndian.AppendUint32(buf, relID)
	buf = append(buf, 'N')
	buf = append(buf, encodeTupleData(values)...)
	return buf
}

func encodeDeleteMsg(relID uint32, values []string) []byte {
	var buf []byte
	buf = append(buf, 'D')
	buf = binary.BigEndian.AppendUint32(buf, relID)
	buf = append(buf, 'O')
	buf = append(buf, encodeTupleData(values)...)
	return buf
}

func encodeTruncateMsg(relIDs []uint32) []byte {
	var buf []byte
	buf = append(buf, 'T')
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(relIDs)))
	buf = append(buf, 0)
	for _, id := range relIDs {
		buf = binary.BigEndian.AppendUint32(buf, id)
	}
	return buf
}

func encodeTypeMsg() []byte {
	var buf []byte
	buf = append(buf, 'Y')
	buf = binary.BigEndian.AppendUint32(buf, 1)
	buf = append(buf, 0)
	buf = append(buf, 0)
	return buf
}

func encodeOriginMsg() []byte {
	var buf []byte
	buf = append(buf, 'O')

	buf = append(buf, 0, 0, 0, 0, 0, 0, 0, 0)
	buf = append(buf, []byte("origin")...)
	buf = append(buf, 0)
	return buf
}

func TestProcessWALMessageBadWALData(t *testing.T) {
	logger := zerolog.Nop()
	fc := newFakeConn(nil)
	r := newReaderForTest(fc, logger)
	ctx := context.Background()
	txBld := &txBuilder{}
	relCache := newRelationCache(nil)

	err := r.processWALMessage(ctx, []byte{}, txBld, relCache)

	if err != nil {
		t.Errorf("bad WAL data should not return fatal error, got: %v", err)
	}
}

func TestRunLoopProcessWALError(t *testing.T) {

	relWAL := encodeRelationMsg(55, "public", "things", []testColumn{
		{flags: 0x01, name: "id", dataType: pgtype.Int4OID},
	})
	msgs := []pgproto3.BackendMessage{
		buildXLogData(relWAL),
		buildXLogData(encodeBeginMsg(999, 99000)),
		buildXLogData(encodeInsertMsg(55, []string{"1"})),
		buildXLogData(encodeCommitMsg(99001)),
	}
	fc := newFakeConn(msgs)

	logger := zerolog.Nop()

	r := &Reader{
		log:      logger,
		txCh:     make(chan Tx),
		replConn: fc,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := r.runLoop(ctx)
	if !errors.Is(err, context.Canceled) || !strings.HasPrefix(err.Error(), "wal: processWALMessage") {
		t.Errorf("runLoop = %v; want context.Canceled from the delivery", err)
	}
}

// runStandby runs the loop for some fake time. The reader is made outside the
// bubble, so that the test can use it afterwards.
func runStandby(t *testing.T, fc *fakeReplConn, log zerolog.Logger, lifetime time.Duration) *Reader {
	t.Helper()
	r := newReaderForTest(fc, log)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), lifetime)
		defer cancel()
		r.runLoop(ctx) //nolint:errcheck
	})
	return r
}

func TestStandby_IdleLoopNeverOverlapsReceiveAndSend(t *testing.T) {
	fc := newFakeConn(nil)
	runStandby(t, fc, zerolog.Nop(), 3*standbyInterval+time.Second)

	if got := len(fc.AckCalls()); got != 3 {
		t.Errorf("sent %d standby ACKs in 3 intervals; want 3", got)
	}
	if v := fc.violations.Load(); v != 0 {
		t.Errorf("SendACK overlapped ReceiveMessage %d times; PgConn must have one owner", v)
	}
}

func TestStandby_BusyStreamStillACKsEveryInterval(t *testing.T) {
	fc := newFakeConn(nil)
	fc.repeat = buildKeepaliveMsg(false)
	runStandby(t, fc, zerolog.Nop(), 10*standbyInterval+time.Second)

	if got := len(fc.AckCalls()); got != 10 {
		t.Errorf("busy stream sent %d standby ACKs in 10 intervals; want 10", got)
	}
	if v := fc.violations.Load(); v != 0 {
		t.Errorf("SendACK overlapped ReceiveMessage %d times", v)
	}
}

func onlyACK(t *testing.T, fc *fakeReplConn) pglogrepl.StandbyStatusUpdate {
	t.Helper()
	acks := fc.AckCalls()
	if len(acks) != 1 {
		t.Fatalf("%d standby ACKs; want 1", len(acks))
	}
	return acks[0]
}

func TestStandby_StatusCarriesAckLSN(t *testing.T) {
	fc := newFakeConn([]pgproto3.BackendMessage{buildKeepaliveAt(0xABCD, true)})
	runStandby(t, fc, zerolog.Nop(), time.Second)

	ssu := onlyACK(t, fc)
	if ssu.WALWritePosition != 0xABCD || ssu.WALFlushPosition != 0xABCD || ssu.WALApplyPosition != 0xABCD {
		t.Errorf("standby positions = %v/%v/%v; want 0xABCD", ssu.WALWritePosition, ssu.WALFlushPosition, ssu.WALApplyPosition)
	}
	if ssu.ClientTime.IsZero() {
		t.Error("standby ClientTime is zero")
	}
	if !ssu.ReplyRequested {
		t.Error("standby update does not ask for a reply")
	}
}

// PG 15+ skips empty transactions, so writes to unpublished tables arrive only
// as keepalives; their ServerWALEnd must be acknowledged or the slot pins WAL.
func TestStandby_KeepaliveAdvancesAckWhenIdle(t *testing.T) {
	fc := newFakeConn([]pgproto3.BackendMessage{
		buildKeepaliveAt(0x100, false),
		buildKeepaliveAt(0x200, false),
		buildKeepaliveAt(0x300, true),
	})
	runStandby(t, fc, zerolog.Nop(), time.Second)

	if got := onlyACK(t, fc).WALFlushPosition; got != 0x300 {
		t.Errorf("ACK flush = %v; want latest ServerWALEnd 0/300", got)
	}
}

func TestStandby_KeepaliveDoesNotAdvancePastOpenTx(t *testing.T) {
	fc := newFakeConn([]pgproto3.BackendMessage{
		buildKeepaliveAt(0x100, false),
		buildXLogData(encodeBeginMsg(7, 0x500)),
		buildKeepaliveAt(0x900, true),
	})
	runStandby(t, fc, zerolog.Nop(), time.Second)

	if got := onlyACK(t, fc).WALFlushPosition; got != 0x100 {
		t.Errorf("ACK flush with open tx = %v; want 0/100 (not past the tx)", got)
	}
}

func TestStandby_CommitAdvancesAck(t *testing.T) {
	fc := newFakeConn([]pgproto3.BackendMessage{
		buildKeepaliveAt(0x100, false),
		buildXLogData(encodeBeginMsg(7, 0x500)),
		buildKeepaliveAt(0x900, false),
		buildXLogData(encodeCommitMsg(0x500)),
		buildKeepaliveAt(0x400, true), // stale keepalive never moves ack back
	})
	r := runStandby(t, fc, zerolog.Nop(), time.Second)

	if got := onlyACK(t, fc).WALFlushPosition; got != 0x500 {
		t.Errorf("ACK flush after commit = %v; want 0/500", got)
	}
	if got := r.CurrentLSN(); got != 0x500 {
		t.Errorf("CurrentLSN = %v; want 0/500", got)
	}
}

func TestStandby_SendErrorLogging(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		logged bool
	}{
		{"success", nil, false},
		{"send error", errors.New("fake send-ack error"), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := newFakeConn(nil)
			fc.sendACKErr = tc.err
			var buf bytes.Buffer
			runStandby(t, fc, zerolog.New(&buf), 2*standbyInterval+time.Second)

			want := 0
			if tc.logged {
				want = 2
			}
			if got := len(fc.AckCalls()); got != 2 {
				t.Errorf("sent %d standby ACKs in 2 intervals; want 2", got)
			}
			if got := strings.Count(buf.String(), "standby status update failed"); got != want {
				t.Errorf("standby failure warnings = %d; want %d", got, want)
			}
		})
	}
}

// silentConn answers like a PostgreSQL that sends msgs[n] after n receive
// timeouts, and nothing else.
type silentConn struct {
	*fakeReplConn
	msgs     map[int][]pgproto3.BackendMessage
	timeouts int
}

func (c *silentConn) ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	if due := c.msgs[c.timeouts]; len(due) > 0 {
		c.msgs[c.timeouts] = due[1:]
		return due[0], nil
	}
	<-ctx.Done()
	c.timeouts++
	return nil, ctx.Err()
}

func TestReader_SilenceLimit(t *testing.T) {
	const lost = "has not answered"

	run := func(t *testing.T, conn *silentConn, lifetime time.Duration) (*Reader, <-chan error) {
		conn.fakeReplConn = newFakeConn(nil)
		r := newReaderForTest(conn, zerolog.Nop())
		r.txCh = make(chan Tx)
		ctx, cancel := context.WithTimeout(t.Context(), lifetime)
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- r.runLoop(ctx) }()
		return r, done
	}

	t.Run("silent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			conn := &silentConn{}
			start := time.Now()
			_, done := run(t, conn, time.Hour)
			if err := <-done; err == nil || !strings.Contains(err.Error(), lost) {
				t.Errorf("runLoop = %v; want %q", err, lost)
			}
			if conn.timeouts != 12 || time.Since(start) != time.Minute {
				t.Errorf("gave up after %d timeouts and %v; want 12 and 1m", conn.timeouts, time.Since(start))
			}
		})
	})

	t.Run("answers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			conn := &silentConn{msgs: map[int][]pgproto3.BackendMessage{11: {buildKeepaliveMsg(false)}}}
			// Ends in the middle of the 12th interval after the message.
			_, done := run(t, conn, 22*standbyInterval+standbyInterval/2)
			if err := <-done; !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), lost) {
				t.Errorf("runLoop = %v; want the end of the context", err)
			}
			if conn.timeouts != 23 { // the last one is the context's own end
				t.Errorf("timeouts = %d; want 23", conn.timeouts)
			}
		})
	})

	t.Run("busy router", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			conn := &silentConn{msgs: map[int][]pgproto3.BackendMessage{
				0:  {buildXLogData(encodeBeginMsg(7, 0x500)), buildXLogData(encodeCommitMsg(0x500))},
				11: {&pgproto3.ParameterStatus{}}, // any message counts, not only a keepalive
			}}
			r, done := run(t, conn, time.Hour)
			time.Sleep(10 * time.Minute)
			select {
			case err := <-done:
				t.Fatalf("runLoop = %v while the router was busy", err)
			case <-r.txCh:
			}
			taken := time.Now()
			if err := <-done; err == nil || !strings.Contains(err.Error(), lost) {
				t.Errorf("runLoop = %v; want %q", err, lost)
			}
			if got := time.Since(taken); got != 23*standbyInterval {
				t.Errorf("gave up %v after the router was free; want 11 + 12 intervals", got)
			}
		})
	})
}

// While the router is not draining txCh, the reader must keep the walsender
// alive with standby updates instead of going silent until wal_sender_timeout.
func TestDeliver_ACKsWhileBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fc := newFakeConn(nil)
		r := newReaderForTest(fc, zerolog.Nop())
		r.txCh = make(chan Tx) // unbuffered and never read: delivery blocks

		ctx, cancel := context.WithTimeout(t.Context(), 3*standbyInterval+time.Second)
		defer cancel()
		if err := r.deliver(ctx, Tx{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("deliver err = %v; want context.DeadlineExceeded", err)
		}
		if n := len(fc.AckCalls()); n != 3 {
			t.Fatalf("ACKs while blocked = %d; want 3", n)
		}
	})
}

// A peer that never reads must not block the standby write forever: pglogrepl
// ignores ctx, so only the write deadline bounds it.
func TestPgConnAdapter_SendACKWriteDeadline(t *testing.T) {
	old := standbyWriteTimeout
	standbyWriteTimeout = 50 * time.Millisecond
	t.Cleanup(func() { standbyWriteTimeout = old })

	cfg, err := pgconn.ParseConfig("postgres://walera@127.0.0.1/walera")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	c1, c2 := net.Pipe() // nobody reads c2: every write blocks
	t.Cleanup(func() { _ = c1.Close(); _ = c2.Close() })
	conn, err := pgconn.Construct(&pgconn.HijackedConn{
		Conn:              c1,
		Frontend:          pgproto3.NewFrontend(c1, c1),
		Config:            cfg,
		ParameterStatuses: map[string]string{},
		TxStatus:          'I',
	})
	if err != nil {
		t.Fatalf("pgconn.Construct: %v", err)
	}
	a := &pgConnAdapter{conn: conn}

	start := time.Now()
	err = a.SendACK(context.Background(), pglogrepl.StandbyStatusUpdate{ClientTime: time.Now()})
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("SendACK blocked %v; want < 1s", elapsed)
	}
	var ne net.Error
	if !errors.Is(err, os.ErrDeadlineExceeded) && (!errors.As(err, &ne) || !ne.Timeout()) {
		t.Fatalf("SendACK err = %v; want write timeout", err)
	}
}

func TestReader_NewSlot(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	left, connected := -1, false
	var r *Reader
	var txs <-chan Tx
	r, txs = New(Config{
		ReplicationDSN: "postgres://u@" + fakePostgres(t, 3) + "/db?sslmode=disable&replication=database",
	}, Deps{Logger: zerolog.Nop(), OnSlotCreated: func() {
		left, connected = len(txs), r.Connected()
		cancel()
	}})
	r.txCh <- Tx{ID: 1}
	r.txCh <- Tx{ID: 2}
	if len(txs) != 2 || r.Connected() {
		t.Errorf("before the slot: %d queued, Connected() = %v; want 2, false", len(txs), r.Connected())
	}
	err := r.runOnce(ctx)
	if left != 0 {
		t.Errorf("%d transactions queued once the slot is there; want 0 (runOnce: %v)", left, err)
	}
	if !connected || r.Connected() {
		t.Errorf("Connected() = %v with the slot, %v after the connection; want true, false", connected, r.Connected())
	}
}
