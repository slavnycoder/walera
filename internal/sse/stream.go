package sse

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/router"
)

func (h *Handler) writeSSEHeaders(w http.ResponseWriter, r *http.Request) {
	h.setCommonHeaders(w, r)
	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream")
	hdr.Set("X-Accel-Buffering", "no")
	hdr.Set("Transfer-Encoding", "identity")
	w.WriteHeader(http.StatusOK)
}

var preludeFrame = []byte("retry: 15000\n\n")

// writeChunk is how much a client must take per WriteTimeout.
const writeChunk = 256 << 10

// serveStream runs one subscription end to end. The subscriber is registered
// before the backend reads its snapshot, so no change can fall between the two.
// sc.StartLSN is 0, never a valid position, when the client gave none.
func (h *Handler) serveStream(w http.ResponseWriter, r *http.Request, sc router.SubscriberConfig, channel string) {
	// A snapshot would look live, but no change could follow it, and the next
	// slot closes the stream.
	if !h.deps.WAL.Connected() || !h.deps.Limits.AcquireGlobal() {
		h.writeStatusOnlyError(w, r, http.StatusServiceUnavailable, 5)
		return
	}
	defer h.deps.Limits.ReleaseGlobal()

	cr, ok := h.readCredentials(w, r)
	if !ok {
		return
	}

	// The user is unknown until the backend answers, and answers can be large.
	// Waiting comes before registration: a change that passes meanwhile will be
	// in the snapshot and needs no second one.
	releaseOpen, ok := h.deps.Limits.AcquireOpening(r.Context(), cr.limitKey())
	if !ok {
		h.writeStatusOnlyError(w, r, http.StatusTooManyRequests, 0)
		return
	}
	defer releaseOpen()

	// Read after the wait: an older position lets in changes the snapshot will
	// have, and one from before a failover could skip new ones.
	defaultStart := sc.StartLSN == 0
	if defaultStart {
		sc.StartLSN = h.deps.WAL.CurrentLSN()
	}
	queue, send := h.newQueue(sc.Kind)
	sc.Send = send
	sub := router.NewSubscriber(sc)
	h.deps.Broadcaster.Register(sub)
	defer func() {
		sub.Drop("client_closed")
		h.deps.Broadcaster.Deregister(sub)
	}()
	// The slot may have gone during the wait. A position that moved back means a
	// new slot after a failover, which may have dropped the old streams before
	// this one was registered. A client's own position may be ahead of ours.
	if !h.deps.WAL.Connected() || defaultStart && h.deps.WAL.CurrentLSN() < sc.StartLSN {
		h.writeStatusOnlyError(w, r, http.StatusServiceUnavailable, 5)
		return
	}

	// A dropped subscriber must not wait for a slow backend.
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	context.AfterFunc(sub.Context(), cancel)

	grant, snapshot, err := h.fetchSession(ctx, cr, channel)
	if err != nil {
		// A refusal can be large, and its reader slow: it must not hold up the
		// others. Shorter answers are sent after the handler has returned.
		releaseOpen()
		h.writeAuthError(w, r, err)
		return
	}
	if !h.deps.Limits.AcquirePerUser(grant.UserID) {
		h.writeStatusOnlyError(w, r, http.StatusTooManyRequests, 0)
		return
	}
	defer h.deps.Limits.ReleasePerUser(grant.UserID)
	var hidden []string
	for table := range grant.Tables {
		if h.cfg.Aliases.Hides(table) {
			hidden = append(hidden, table)
		}
	}
	if len(hidden) > 0 {
		slices.Sort(hidden)
		h.deps.Logger.Warn().
			Strs("tables", hidden).
			Str("channel", channel).
			Str("auth_request_id", cr.requestID).
			Msg("auth backend granted tables by names that aliases hide; it must use the aliases")
	}
	// No change carries a hidden name: the stream would open and stay silent.
	if _, ok := grant.Tables[sc.Table]; !ok || h.cfg.Aliases.Hides(sc.Table) {
		h.writeJSON(w, r, http.StatusForbidden, "reason", "not_allowed")
		return
	}

	sess := auth.NewSession(
		auth.SessionConfig{
			InitialMap: grant,
			Channel:    channel,
			DefaultTTL: h.cfg.DefaultTTL,
		},
		auth.SessionDeps{Sub: sub, Client: h.deps.Auth, Logger: h.deps.Logger},
	)

	if clean := sub.Activate(grant); !clean && len(snapshot) > 0 {
		// The root changed while the backend was reading it. Delivery is on
		// now, so a second snapshot cannot be older than the stream.
		var fresh *auth.Whitelist
		if fresh, snapshot, err = h.fetchSession(ctx, cr, channel); err != nil {
			releaseOpen()
			h.writeAuthError(w, r, err)
			return
		}
		// Without a snapshot the client would never learn of the missed change.
		if !sess.Recheck(fresh) || snapshot == nil {
			h.writeStatusOnlyError(w, r, http.StatusServiceUnavailable, 5)
			return
		}
	}
	cr = credentials{requestID: cr.requestID} // this frame lives as long as the stream
	if sub.Context().Err() != nil {
		h.writeStatusOnlyError(w, r, http.StatusServiceUnavailable, 5)
		return
	}

	go sess.RefreshLoop(ctx)

	// Before the snapshot is written: a slow client must not block its own later streams.
	releaseOpen()
	h.writeSSEHeaders(w, r)
	h.deps.Logger.Info().
		Str("subscriber_id", sub.ID).
		Str("kind", string(sub.Kind)).
		Str("channel", channel).
		Str("table", sc.Table).
		Str("pk", sc.PK).
		Str("start_lsn", sc.StartLSN.String()).
		Str("user_id", grant.UserID).
		Str("auth_request_id", cr.requestID).
		Str("client_ip", clientIP(r)).
		Msg("sse subscriber connected")

	h.stream(w, r, sub, queue, snapshot)
}

// newQueue returns a stream's queue and the function the router fills it with.
func (h *Handler) newQueue(kind router.Kind) (queue chan []byte, send func(frame []byte) bool) {
	size := h.cfg.ExactBuffer
	if kind == router.KindWildcard {
		size = h.cfg.WildcardBuffer
	}
	queue = make(chan []byte, size)
	return queue, func(frame []byte) bool {
		select {
		case queue <- frame:
			return true
		default:
			return false
		}
	}
}

// stream owns the response on the handler's goroutine for the subscriber's
// lifetime. The router only enqueues (non-blocking), so a slow client stalls
// nobody but itself and is dropped by the write deadline.
func (h *Handler) stream(w http.ResponseWriter, r *http.Request, sub *router.Subscriber, queue chan []byte, snapshot []byte) {
	rc := http.NewResponseController(w)
	kind := string(sub.Kind)

	write := func(frames ...[]byte) error {
		left := 0 // bytes still covered by the current deadline
		for _, f := range frames {
			for sent := 0; sent < len(f); {
				if left == 0 {
					if err := sub.Context().Err(); sent > 0 && err != nil {
						return err // dropped mid-frame: abandon the rest
					}
					_ = rc.SetWriteDeadline(time.Now().Add(h.cfg.WriteTimeout))
					left = writeChunk
				}
				n := min(len(f)-sent, left)
				if _, err := w.Write(f[sent : sent+n]); err != nil {
					return err
				}
				sent += n
				left -= n
			}
		}
		if err := rc.Flush(); err != nil {
			return err
		}
		// A pending deadline on HTTP/2 resets the stream even while idle.
		_ = rc.SetWriteDeadline(time.Time{})
		return nil
	}

	defer func() {
		sub.Drop("client_closed") // the first drop wins
		reason := sub.Reason()
		h.deps.Metrics.SubscriberDisconnects(reason).Inc()
		h.deps.Logger.Info().Str("subscriber_id", sub.ID).Str("reason", reason).Msg("sse subscriber disconnected")
	}()

	if err := write(preludeFrame, snapshot); err != nil {
		sub.Drop(writeFailureReason(err))
		return
	}

	// Queued frames are discarded on drop: after a revoke they carry the old grant.
	finish := func() {
		switch reason := sub.Reason(); reason {
		case "client_closed": // nobody is left to tell
		case "shutdown":
			_ = write(shutdownBytes)
		default:
			_ = write(errorFrame(reason))
		}
	}

	hb := time.NewTicker(h.cfg.HeartbeatInterval)
	defer hb.Stop()
	for {
		select {
		case frame := <-queue:
			frames := [][]byte{frame}
		batch:
			for len(frames) < cap(queue) {
				select {
				case f := <-queue:
					frames = append(frames, f)
				default:
					break batch
				}
			}
			select {
			case <-sub.Done():
				finish()
				return
			default:
			}
			if err := write(frames...); err != nil {
				sub.Drop(writeFailureReason(err))
				return
			}
			h.deps.Metrics.EventsSent(kind).Add(float64(len(frames)))
			hb.Reset(h.cfg.HeartbeatInterval)
		case <-hb.C:
			if err := write(heartbeatBytes); err != nil {
				sub.Drop(writeFailureReason(err))
				return
			}
		case <-r.Context().Done():
			return
		case <-sub.Done():
			finish()
			return
		}
	}
}

// clientIP is the TCP peer; it only feeds the client_ip log field.
func clientIP(r *http.Request) string {
	host, _, _ := net.SplitHostPort(r.RemoteAddr) // net/http always sets host:port
	return host
}

func writeFailureReason(err error) string {
	var ne net.Error
	if errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
		return "slow_consumer"
	}
	return "client_closed"
}
