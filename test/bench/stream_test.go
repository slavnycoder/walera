//go:build linux

package main

import (
	"bufio"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestReadFrames(t *testing.T) {
	long := strings.Repeat("x", 3*readBuffer)
	in := "retry: 15000\n\nevent: initial_data\ndata: {\"version\":3}\n\n:\n\n" +
		"event: tx\nid: 1\ndata: " + long + "\n\nevent: error\ndata: {\"reason\":\"multi_root\"}\n\n"
	type frame struct {
		event string
		head  int
		size  int
	}
	var got []frame
	err := readFrames(bufio.NewReaderSize(strings.NewReader(in), readBuffer), func(event string, head []byte, size int) {
		got = append(got, frame{event, len(head), size})
	})
	if !errors.Is(err, io.EOF) {
		t.Errorf("err = %v, want EOF", err)
	}
	want := []frame{
		{"initial_data", 13, 20},
		{"tx", readBuffer - len("data: "), len("data: ") + len(long) + 1},
		{"error", 23, 30},
	}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("frame %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestSeen(t *testing.T) {
	for _, tc := range []struct {
		name     string
		snapshot int64
		versions []int64
		bad      bool
	}{
		{"in order", 3, []int64{4, 5, 6}, false},
		{"the snapshot has the first changes already", 5, []int64{4, 5, 6}, false},
		{"lost after the snapshot", 3, []int64{5}, true},
		{"lost later", 3, []int64{4, 6}, true},
		{"repeated", 3, []int64{4, 4}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s stream
			_ = s.seen("initial_data", tc.snapshot)
			bad := false
			for _, v := range tc.versions {
				bad = s.seen("tx", v) != nil || bad
			}
			if bad != tc.bad {
				t.Errorf("reported %t, want %t", bad, tc.bad)
			}
		})
	}
}

func TestArrived_CountsOnlyTheWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClients("")
		at := func(d time.Duration) []byte {
			return []byte(`{"tx_id":1,"commit_ts":"` + time.Now().Add(d).UTC().Format(time.RFC3339Nano) + `"}`)
		}
		c.arrived(at(0), 10) // no window yet
		c.from.Store(time.Now().UnixNano())
		c.arrived(at(-time.Second), 10)
		time.Sleep(time.Second)
		c.arrived(at(-300*time.Millisecond), 10)
		c.to.Store(time.Now().UnixNano())
		c.arrived(at(0), 10)
		if c.frames.Load() != 1 || c.bytes.Load() != 10 || c.latency.quantile(1) != 300*time.Millisecond {
			t.Errorf("got %d frames, %d bytes, max %v; want one of 300ms", c.frames.Load(), c.bytes.Load(), c.latency.quantile(1))
		}
		c.arrived([]byte(`{}`), 2)
		if c.snapshotProblems()["a frame without commit_ts"] != 1 {
			t.Errorf("problems = %v", c.snapshotProblems())
		}
	})
}

func TestOpen(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer u1" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Transfer-Encoding", "identity")
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		if r.URL.Path == "/sse/v1/orders/1" { // it dies in the middle of the step
			_, _ = io.WriteString(w, "event: error\ndata: {\"reason\":\"slow_consumer\"}\n\n")
			return
		}
		<-r.Context().Done()
	}))
	srv.Config.Protocols = new(http.Protocols)
	srv.Config.Protocols.SetHTTP1(true)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	defer srv.Close()

	for _, h2 := range []bool{false, true} {
		c := newClients(srv.Listener.Addr().String())
		if err := c.open(t.Context(), &stream{channel: "orders/1", user: "nobody", h2: h2}); err == nil || err.Error() != "status 401" {
			t.Errorf("h2=%t: refused stream: err = %v, want status 401", h2, err)
		}
		quiet := &stream{channel: "orders/2", user: "u1", h2: h2}
		if err := c.open(t.Context(), quiet); err != nil {
			t.Fatal(err)
		}
		quiet.close()
		if p := c.snapshotProblems(); len(p) != 0 {
			t.Errorf("h2=%t: closing a stream is a problem: %v", h2, p)
		}
		dead := &stream{channel: "orders/1", user: "u1", h2: h2}
		if err := c.open(t.Context(), dead); err != nil {
			t.Fatal(err)
		}
		<-dead.done
		if n := c.snapshotProblems()[`stream ended: error {"reason":"slow_consumer"}`]; n != 1 {
			t.Errorf("h2=%t: problems = %v, want the reason once", h2, c.snapshotProblems())
		}
	}
}
