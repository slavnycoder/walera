package sse

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/walera/walera/internal/router"
)

func (f *fakeBroadcaster) waitSubs(t *testing.T, n int) []*router.Subscriber {
	t.Helper()
	var subs []*router.Subscriber
	waitFor(t, fmt.Sprintf("%d registered subscribers", n), func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		subs = slices.Clone(f.subs)
		return len(subs) >= n
	})
	return subs[:n]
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

func newTestSub(kit *testHandlerKit) (*router.Subscriber, chan []byte) {
	queue, send := kit.h.newQueue(router.KindExact)
	return router.NewSubscriber(router.SubscriberConfig{
		Kind: router.KindExact, Schema: "public", Table: "users", PK: "42", Send: send,
	}), queue
}

const testPrelude = "retry: 15000\n\n"

// A client that stops reading must stall only its own stream.
func TestStream_SlowClientDoesNotStallOthers(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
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
	start := time.Now()
	readUntilContains(t, fastResp.Body, frame)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("the fast client waited %v while another one was stuck", d)
	}

	select {
	case <-slowSub.Done():
	case <-time.After(8 * time.Second):
		t.Fatal("slow client was never dropped")
	}
	if got := slowSub.Reason(); got != "slow_consumer" {
		t.Fatalf("slow Reason = %q; want slow_consumer", got)
	}
	fastSub.Drop("test")
}

// On HTTP/2 a leftover write deadline resets an idle stream.
func TestStream_H2IdleLongerThanWriteTimeout(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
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
	sub := kit.bc.waitSubs(t, 1)[0]
	readUntilContains(t, resp.Body, testPrelude)

	time.Sleep(time.Second)
	frame := "event: tx\ndata: {\"k\":1}\n\n"
	if !sub.Send([]byte(frame)) {
		t.Fatalf("Send returned false after idle; Reason = %q", sub.Reason())
	}
	readUntilContains(t, resp.Body, frame)
	if got := sub.Reason(); got != "" {
		t.Fatalf("Reason = %q; want empty (stream alive)", got)
	}
	sub.Drop("test")
}

// Without hijack, Server.Shutdown waits for SSE handlers; a shutdown drop must release them.
func TestStream_ServerShutdownCompletesAfterDrop(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	srv := newTestServer(t, kit.h)

	resp := openStream(t, http.DefaultClient, srv.URL+"/sse/v1/users/42")
	sub := kit.bc.waitSubs(t, 1)[0]
	readUntilContains(t, resp.Body, testPrelude)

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

// streamWriter records the bytes written under each deadline and the flushes,
// and can run a hook on each write.
type streamWriter struct {
	*httptest.ResponseRecorder
	spans            []int
	cleared, flushes int
	onWrite          func()
}

func (w *streamWriter) SetWriteDeadline(at time.Time) error {
	if at.IsZero() {
		w.cleared++
	} else {
		w.spans = append(w.spans, 0)
	}
	return nil
}

func (w *streamWriter) Write(p []byte) (int, error) {
	if w.onWrite != nil {
		w.onWrite()
	}
	w.spans[len(w.spans)-1] += len(p)
	return w.ResponseRecorder.Write(p)
}

func (w *streamWriter) Flush() { w.flushes++ }

func TestStream_Writes(t *testing.T) {
	t.Parallel()
	var small [][]byte
	for i := range 8 {
		small = append(small, bytes.Repeat([]byte{byte('a' + i)}, 100<<10))
	}
	for _, tc := range []struct {
		name     string
		snapshot []byte
		queued   [][]byte
		flushes  int
	}{
		{"large_snapshot", bytes.Repeat([]byte("x"), 1<<20), nil, 1},
		{"queued_frames_in_one_batch", nil, small, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			kit := newTestHandler(t, nil)
			synctest.Test(t, func(t *testing.T) {
				sub, queue := newTestSub(kit)
				for _, frame := range tc.queued {
					sub.Send(frame)
				}
				w := &streamWriter{ResponseRecorder: httptest.NewRecorder()}
				go kit.h.stream(w, httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil), sub, queue, tc.snapshot)
				synctest.Wait()
				if want := testPrelude + string(tc.snapshot) + string(bytes.Join(tc.queued, nil)); w.Body.String() != want {
					t.Errorf("body of %d bytes; want the prelude, the snapshot and the frames in order, %d", w.Body.Len(), len(want))
				}
				// Less would mean a renewal per frame, more a chunk without one.
				if got := slices.Max(w.spans); got != 256<<10 {
					t.Errorf("most bytes under one deadline = %d; want 256 KiB", got)
				}
				if w.flushes != tc.flushes || w.cleared != tc.flushes {
					t.Errorf("%d flushes, deadline cleared %d times; want %d of both", w.flushes, w.cleared, tc.flushes)
				}
				sub.Drop("test")
				synctest.Wait()
			})
		})
	}
}

func TestStream_NoFramesAfterRevoke(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	for range 20 { // select picks a ready case at random
		sub, queue := newTestSub(kit)
		sub.Send([]byte("event: tx\ndata: {\"leak\":true}\n\n"))
		sub.Drop("auth_revoked")
		w := httptest.NewRecorder()
		kit.h.stream(w, httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil), sub, queue, nil)
		if got, want := w.Body.String(), testPrelude+string(errorFrame("auth_revoked")); got != want {
			t.Fatalf("body = %q; want %q", got, want)
		}
	}
}

// A client that goes away is counted as client_closed, not left unlabelled.
func TestStream_RequestCancelCountsClientClosed(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	sub, queue := newTestSub(kit)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	kit.h.stream(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, http.MethodGet, "/sse/v1/users/42", nil), sub, queue, nil)
	wantOneDisconnect(t, kit, "client_closed")
}

// Shutdown must not wait for a slow client to finish a large snapshot.
func TestStream_DropStopsLargeFrameMidway(t *testing.T) {
	t.Parallel()
	kit := newTestHandler(t, nil)
	sub, queue := newTestSub(kit)
	w := &streamWriter{ResponseRecorder: httptest.NewRecorder(), onWrite: func() { sub.Drop("shutdown") }}
	r := httptest.NewRequest(http.MethodGet, "/sse/v1/users/42", nil)
	kit.h.stream(w, r, sub, queue, make([]byte, 8<<20))
	body := w.Body.String()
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
	kit := newTestHandler(t, nil)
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
