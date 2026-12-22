package sse

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/walera/walera/internal/router"
)

func (f *fakeBroadcaster) waitSubs(t *testing.T, n int) []*router.Subscriber {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		if len(f.subs) >= n {
			out := append([]*router.Subscriber(nil), f.subs[:n]...)
			f.mu.Unlock()
			return out
		}
		f.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatalf("fakeBroadcaster: %d subscribers not registered within 2s", n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func openStream(t *testing.T, client *http.Client, url string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	req.Header.Set("Authorization", "Bearer valid")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func runTestStream(kit *testHandlerKit, w http.ResponseWriter, r *http.Request, sub *router.Subscriber) {
	queue := kit.h.wireQueue(sub)
	kit.h.bc.Register(sub)
	kit.h.stream(w, r, sub, queue, nil)
}

const testPrelude = "retry: 15000\n\n"

func TestStream_DeliversSentFrame(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	validMapBackend(kit.backend)
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	sub := kit.bc.firstSub(t)
	frame := "event: tx\ndata: {\"k\":1}\n\n"
	if !sub.Send([]byte(frame)) {
		t.Fatal("Send returned false on an empty queue")
	}

	body := string(readUntil(t, resp.Body, len(testPrelude)+len(frame), 2*time.Second))
	if !strings.Contains(body, frame) {
		t.Fatalf("body = %q; want it to contain %q", body, frame)
	}
	sub.Drop("test")
}

// A client that stops reading must stall only its own stream.
func TestStream_SlowClientDoesNotStallOthers(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	validMapBackend(kit.backend)
	srv := newTestServer(t, kit.h)

	dialRaw(t, srv.Listener.Addr().String(), rawRequest)
	slowSub := kit.bc.waitSubs(t, 1)[0]

	fastResp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/2")
	fastSub := kit.bc.waitSubs(t, 2)[1]

	// Fill the slow client's socket buffers and queue until Send keeps refusing:
	// loopback buffers can absorb megabytes, so one refusal may be transient.
	big := []byte("data: " + strings.Repeat("x", 64*1024) + "\n\n")
	filled := false
	var refusedSince time.Time
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if slowSub.Send(big) {
			refusedSince = time.Time{}
			continue
		}
		if refusedSince.IsZero() {
			refusedSince = time.Now()
		} else if time.Since(refusedSince) > 200*time.Millisecond {
			filled = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !filled {
		t.Fatal("slow client's queue never filled")
	}

	frame := "event: tx\ndata: {\"fast\":true}\n\n"
	if !fastSub.Send([]byte(frame)) {
		t.Fatal("fast Send returned false")
	}
	body := string(readUntil(t, fastResp.Body, len(testPrelude)+len(frame), time.Second))
	if !strings.Contains(body, frame) {
		t.Fatalf("fast client body = %q; want %q within 1s while another client is stuck", body, frame)
	}

	select {
	case <-slowSub.Done():
	case <-time.After(8 * time.Second):
		t.Fatal("slow client was never dropped")
	}
	// Done can fire via the request context (net/http cancels it on the failed
	// write) a moment before the handler records the reason.
	for deadline := time.Now().Add(time.Second); slowSub.Reason() == "" && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	if got := slowSub.Reason(); got != "slow_consumer" {
		t.Fatalf("slow Reason = %q; want slow_consumer", got)
	}
	fastSub.Drop("test")
}

func TestStream_ServesOverTLS(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		http2 bool
	}{{"http1", false}, {"h2", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil, nil)
			validMapBackend(kit.backend)
			mux := http.NewServeMux()
			kit.h.Routes(mux)
			srv := httptest.NewUnstartedServer(mux)
			srv.EnableHTTP2 = tc.http2
			srv.StartTLS()
			t.Cleanup(srv.Close)

			resp := openStream(t, srv.Client(), srv.URL+"/sse/v1/users/42")
			if got := resp.ProtoMajor; got != map[bool]int{false: 1, true: 2}[tc.http2] {
				t.Fatalf("ProtoMajor = %d", got)
			}
			body := string(readUntil(t, resp.Body, len(testPrelude), 2*time.Second))
			if !strings.HasPrefix(body, testPrelude) {
				t.Fatalf("body = %q; want prelude %q", body, testPrelude)
			}
			kit.bc.firstSub(t).Drop("test")
		})
	}
}

// gatedWriter blocks Write while gate is armed so frames can pile up in the queue.
type gatedWriter struct {
	mu      sync.Mutex
	buf     strings.Builder
	hdr     http.Header
	gate    chan struct{}
	blocked chan struct{}
	flushes int
}

func (g *gatedWriter) Header() http.Header { return g.hdr }
func (g *gatedWriter) WriteHeader(int)     {}
func (g *gatedWriter) Flush() {
	g.mu.Lock()
	g.flushes++
	g.mu.Unlock()
}

func (g *gatedWriter) flushCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.flushes
}

func (g *gatedWriter) Write(p []byte) (int, error) {
	g.mu.Lock()
	gate := g.gate
	g.mu.Unlock()
	if gate != nil {
		close(g.blocked)
		<-gate
		g.mu.Lock()
		g.gate = nil
		g.mu.Unlock()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.Write(p)
}

func (g *gatedWriter) String() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.String()
}

func TestStream_NoFramesAfterRevokeErrorFrame(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	gw := &gatedWriter{hdr: http.Header{}, blocked: make(chan struct{})}
	sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: "users", PK: "42"})
	r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil)
	done := make(chan struct{})
	go func() { defer close(done); runTestStream(kit, gw, r, sub) }()
	kit.bc.firstSub(t)

	gate := make(chan struct{})
	gw.mu.Lock()
	gw.gate = gate
	gw.mu.Unlock()
	if !sub.Send([]byte("event: tx\ndata: {\"ok\":true}\n\n")) {
		t.Fatal("Send returned false")
	}
	<-gw.blocked
	for i := 0; i < 8; i++ {
		if !sub.Send([]byte("event: tx\ndata: {\"leak\":true}\n\n")) {
			t.Fatalf("leak Send %d returned false", i)
		}
	}
	sub.Drop("auth_revoked")
	close(gate)
	<-done

	body := gw.String()
	if !strings.Contains(body, `"reason":"auth_revoked"`) {
		t.Fatalf("body = %q; want auth_revoked error frame", body)
	}
	if strings.Contains(body, "leak") {
		t.Fatalf("frame queued before the revoke was delivered: %q", body)
	}
}

// On HTTP/2 a leftover write deadline resets an idle stream.
func TestStream_H2IdleLongerThanWriteTimeout(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	validMapBackend(kit.backend)
	kit.h.cfg.WriteTimeout = 300 * time.Millisecond
	kit.h.cfg.HeartbeatInterval = 5 * time.Second
	mux := http.NewServeMux()
	kit.h.Routes(mux)
	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)

	resp := openStream(t, srv.Client(), srv.URL+"/sse/v1/users/42")
	if resp.ProtoMajor != 2 {
		t.Fatalf("ProtoMajor = %d; want 2", resp.ProtoMajor)
	}
	sub := kit.bc.firstSub(t)
	_ = readUntil(t, resp.Body, len(testPrelude), 2*time.Second)

	time.Sleep(time.Second)
	frame := "event: tx\ndata: {\"k\":1}\n\n"
	if !sub.Send([]byte(frame)) {
		t.Fatalf("Send returned false after idle; Reason = %q", sub.Reason())
	}
	body := string(readUntil(t, resp.Body, len(frame), 2*time.Second))
	if !strings.Contains(body, frame) {
		t.Fatalf("body = %q; want %q after idle", body, frame)
	}
	if got := sub.Reason(); got != "" {
		t.Fatalf("Reason = %q; want empty (stream alive)", got)
	}
	sub.Drop("test")
}

// Without hijack, Server.Shutdown waits for SSE handlers; a shutdown drop must release them.
func TestStream_ServerShutdownCompletesAfterDrop(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	validMapBackend(kit.backend)
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	sub := kit.bc.firstSub(t)
	_ = readUntil(t, resp.Body, len(testPrelude), 2*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Config.Shutdown(ctx) }()
	sub.Drop("shutdown")

	if err := <-errCh; err != nil {
		t.Fatalf("Shutdown: %v; want nil within 2s after the shutdown drop", err)
	}
	rest, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(rest), "event: shutdown") {
		t.Fatalf("body = %q; want shutdown frame", rest)
	}
}

// A stream registering after Broadcaster.Shutdown's snapshot must still be released.
func TestStream_OpenAfterBroadcasterShutdown_Gets503(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	validMapBackend(kit.backend)
	bc, _ := routeThrough(t, kit)
	srv := newTestServer(t, kit.h)

	bc.Shutdown()

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "5" {
		t.Fatalf("status = %d, Retry-After = %q; want 503 and 5", resp.StatusCode, resp.Header.Get("Retry-After"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Config.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v; want nil within 2s", err)
	}
}

func TestStream_BatchesQueuedFramesIntoOneFlush(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	gw := &gatedWriter{hdr: http.Header{}, blocked: make(chan struct{})}
	sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: "users", PK: "42"})
	r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil)
	done := make(chan struct{})
	go func() { defer close(done); runTestStream(kit, gw, r, sub) }()
	kit.bc.firstSub(t)

	gate := make(chan struct{})
	gw.mu.Lock()
	gw.gate = gate
	gw.mu.Unlock()
	if !sub.Send([]byte("data: 0\n\n")) {
		t.Fatal("Send 0 returned false")
	}
	<-gw.blocked
	for i := 1; i <= 5; i++ {
		if !sub.Send([]byte(fmt.Sprintf("data: %d\n\n", i))) {
			t.Fatalf("Send %d returned false", i)
		}
	}
	before := gw.flushCount()
	close(gate)

	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(gw.String(), "data: 5\n\n") {
		if time.Now().After(deadline) {
			t.Fatalf("frames not delivered: %q", gw.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
	// frame 0 + one batch for 1..5; a heartbeat may add one more.
	if got := gw.flushCount() - before; got > 3 {
		t.Fatalf("flushes for 6 frames = %d; want <= 3 (queued frames batched)", got)
	}
	body := gw.String()
	for i := 0; i < 5; i++ {
		if strings.Index(body, fmt.Sprintf("data: %d\n", i)) > strings.Index(body, fmt.Sprintf("data: %d\n", i+1)) {
			t.Fatalf("frames out of order: %q", body)
		}
	}
	sub.Drop("test")
	<-done
}

// A shutdown too late to be answered with 503 still ends the stream with an
// explicit frame, not a bare disconnect.
func TestStream_LateShutdownGetsShutdownFrame(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	gw := &gatedWriter{hdr: http.Header{}, blocked: make(chan struct{})}
	sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: "users", PK: "42"})
	r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil)
	sub.Drop("shutdown")
	runTestStream(kit, gw, r, sub)

	body := gw.String()
	if !strings.HasPrefix(body, testPrelude) {
		t.Fatalf("body = %q; want prelude first", body)
	}
	if !strings.Contains(body, "event: shutdown") {
		t.Fatalf("body = %q; want a shutdown frame", body)
	}
}

// A client that goes away is counted as client_closed, not left unlabelled.
func TestStream_RequestCancelCountsClientClosed(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: "users", PK: "42"})
	ctx, cancel := context.WithCancel(context.Background())
	r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil).WithContext(ctx)
	done := make(chan struct{})
	go func() { defer close(done); runTestStream(kit, httptest.NewRecorder(), r, sub) }()
	kit.bc.firstSub(t)
	cancel()
	<-done
	if got := sub.Reason(); got != "client_closed" {
		t.Fatalf("Reason = %q; want client_closed", got)
	}
	wantOneDisconnect(t, kit, "client_closed")
}

func wantOneDisconnect(t *testing.T, kit *testHandlerKit, reason string) {
	t.Helper()
	var m dto.Metric
	if err := kit.h.metrics.SubscriberDisconnects(reason).Write(&m); err != nil {
		t.Fatal(err)
	}
	if v := m.GetCounter().GetValue(); v != 1 {
		t.Errorf("disconnects{%s} = %v; want 1", reason, v)
	}
}

// deadlineWriter records the bytes written under each deadline and can run a
// hook on each write.
type deadlineWriter struct {
	gatedWriter
	spans   []int
	onWrite func()
}

func (d *deadlineWriter) SetWriteDeadline(at time.Time) error {
	if !at.IsZero() {
		d.spans = append(d.spans, 0)
	}
	return nil
}

func (d *deadlineWriter) Write(p []byte) (int, error) {
	if d.onWrite != nil {
		d.onWrite()
	}
	d.spans[len(d.spans)-1] += len(p)
	return d.gatedWriter.Write(p)
}

func TestStream_DeadlineCovers256KiB(t *testing.T) {
	t.Parallel()
	small := []byte(strings.Repeat("x", 100<<10))
	for _, tc := range []struct {
		name     string
		snapshot []byte
		queued   int // small frames, sent as one batch
		want     int
	}{
		{"one_large_frame", []byte(strings.Repeat("x", 1<<20)), 0, 1 << 20},
		{"batch_of_small_frames", nil, 8, 8 * len(small)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil, nil)
			sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: "users", PK: "42"})
			defer sub.Drop("test")
			queue := kit.h.wireQueue(sub)
			for range tc.queued {
				sub.Send(small)
			}
			dw := &deadlineWriter{gatedWriter: gatedWriter{hdr: http.Header{}}}
			done := make(chan struct{})
			go func() {
				defer close(done)
				kit.h.stream(dw, httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil), sub, queue, tc.snapshot)
			}()
			waitFor(t, "all the data", func() bool { return strings.Count(dw.String(), "x") == tc.want })
			sub.Drop("test")
			<-done
			// Less would mean a renewal per frame, more a chunk without one.
			if got := slices.Max(dw.spans); got != 256<<10 {
				t.Errorf("most bytes under one deadline = %d; want 256 KiB", got)
			}
		})
	}
}

// Shutdown must not wait for a slow client to finish a large snapshot.
func TestStream_DropStopsLargeFrameMidway(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil, nil)
	sub := router.NewSubscriber(router.SubscriberConfig{Kind: router.KindExact, Schema: "public", Table: "users", PK: "42"})
	dw := &deadlineWriter{gatedWriter: gatedWriter{hdr: http.Header{}}, onWrite: func() { sub.Drop("shutdown") }}
	r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil)
	kit.h.stream(dw, r, sub, kit.h.wireQueue(sub), make([]byte, 8<<20))
	body := dw.String()
	if len(body) > 1<<20 {
		t.Errorf("wrote %d bytes after the drop; want the rest abandoned", len(body))
	}
	if strings.Contains(body, "event:") {
		t.Error("frame written into the middle of an unfinished one")
	}
	wantOneDisconnect(t, kit, "shutdown")
}

// Not parallel: it measures the heap.
func TestStream_SnapshotIsReleasedAfterSend(t *testing.T) {
	const size, streams = 4 << 20, 8
	kit := newTestHandler(t, nil, nil)
	body := []byte(`{"user_id":"u1","tables":{"users":["id"]},"ttl_seconds":60,"initial_data":"` +
		strings.Repeat("x", size) + `"}`)
	kit.backend.SetResp(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) })
	srv := newTestServer(t, kit.h)

	heap := func() uint64 {
		runtime.GC()
		runtime.GC() // the second pass empties sync.Pool victims
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	before := heap()
	for range streams {
		resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
		if _, err := io.CopyN(io.Discard, resp.Body, size); err != nil {
			t.Fatal(err)
		}
	}
	for _, sub := range kit.bc.waitSubs(t, streams) {
		defer sub.Drop("test")
	}
	time.Sleep(100 * time.Millisecond) // let the handlers reach their loop
	if after := heap(); after > before+size*streams/2 {
		t.Errorf("heap grew by %d MiB with %d idle streams; want snapshots freed", (after-before)>>20, streams)
	}
}
