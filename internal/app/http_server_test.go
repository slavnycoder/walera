package app

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/health"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/metrics"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/sse"
)

// h2cRequest is a raw HTTP/2 GET whose sender grants the largest flow-control
// window there is, so only TCP can hold the response back.
func h2cRequest(path string) []byte {
	const maxWindow = 1<<31 - 1
	frame := func(kind, flags byte, stream uint32, payload []byte) []byte {
		b := binary.BigEndian.AppendUint32(nil, uint32(len(payload))<<8|uint32(kind))
		return append(binary.BigEndian.AppendUint32(append(b, flags), stream), payload...)
	}
	var headers []byte
	for _, kv := range [][2]string{
		{":method", "GET"}, {":scheme", "http"}, {":path", path}, {":authority", "x"}, {"authorization", "Bearer valid"},
	} {
		headers = append(headers, 0, byte(len(kv[0]))) // HPACK literal, not indexed
		headers = append(headers, kv[0]...)
		headers = append(headers, byte(len(kv[1])))
		headers = append(headers, kv[1]...)
	}
	req := []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
	req = append(req, frame(4, 0, 0, binary.BigEndian.AppendUint32([]byte{0, 4}, maxWindow))...) // SETTINGS_INITIAL_WINDOW_SIZE
	req = append(req, frame(8, 0, 0, binary.BigEndian.AppendUint32(nil, maxWindow-65535))...)    // WINDOW_UPDATE
	return append(req, frame(1, 0x5, 1, headers)...)                                             // HEADERS, END_STREAM|END_HEADERS
}

type connectedWAL struct{}

func (connectedWAL) Connected() bool           { return true }
func (connectedWAL) CurrentLSN() pglogrepl.LSN { return 0 }

func serve(t *testing.T, srv *http.Server) (addr string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return ln.Addr().String()
}

func TestHTTPServer_HeaderLimit(t *testing.T) {
	addr := serve(t, newHTTPServer(AppConfig{SSE: sse.Defaults()}, http.NotFoundHandler()))
	for size, want := range map[int]int{12 << 10: http.StatusNotFound, 32 << 10: http.StatusRequestHeaderFieldsTooLarge} {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr, nil)
		req.Header.Set("X-Large", strings.Repeat("x", size))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%d bytes of headers: status %d, want %d", size, resp.StatusCode, want)
		}
	}
}

func TestHTTPServer_H2CClientNotReading_ReleasesGlobalSlot(t *testing.T) {
	big := strings.Repeat("x", 8<<20)
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"refusal", http.StatusForbidden, big},
		{"snapshot", http.StatusOK, `{"user_id":"u1","tables":{"users":["id"]},"ttl_seconds":60,"initial_data":"` + big + `"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			asked := make(chan struct{})
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				close(asked)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer backend.Close()

			cfg := AppConfig{Auth: auth.Defaults(), SSE: sse.Defaults(), Limits: limits.Defaults()}
			cfg.Auth.BackendURL = backend.URL
			cfg.SSE.WriteTimeout = 300 * time.Millisecond
			cfg.Limits.GlobalConcurrent = 1
			reg, lim, mux := metrics.New(), limits.New(cfg.Limits, limits.Deps{Logger: zerolog.Nop()}), http.NewServeMux()
			sse.NewHandler(cfg.SSE, sse.Deps{
				Broadcaster: router.New(cfg.Router, router.Deps{Logger: zerolog.Nop(), Metrics: reg, Encoder: sse.NewEncoder(maxPayloadBytes)}),
				WAL:         connectedWAL{},
				Auth:        auth.New(cfg.Auth, auth.Deps{Logger: zerolog.Nop(), Metrics: reg}),
				Limits:      lim,
				Logger:      zerolog.Nop(),
				Metrics:     reg,
			}).Routes(mux)

			conn, err := net.Dial("tcp", serve(t, newHTTPServer(cfg, mux)))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.(*net.TCPConn).SetReadBuffer(4 << 10) // or loopback may absorb the whole body
			if _, err := conn.Write(h2cRequest("/sse/v1/users/42")); err != nil {
				t.Fatal(err)
			}

			select {
			case <-asked: // the slot is taken by now
			case <-time.After(5 * time.Second):
				t.Fatal("the request never reached the auth backend")
			}
			for deadline := time.Now().Add(5 * time.Second); !lim.AcquireGlobal(); time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("a client that never reads still holds the global slot")
				}
			}
		})
	}
}

// net/http waits for an announced body before it answers, on every route.
func TestHTTPServer_RefusesBody(t *testing.T) {
	mux := http.NewServeMux()
	health.Routes(mux, func() bool { return true }, metrics.New(), nil)
	addr := serve(t, newHTTPServer(AppConfig{SSE: sse.Defaults()}, mux))
	for _, tc := range []struct {
		request, header string
		want            int
	}{
		{"GET /healthz", "", http.StatusOK},
		{"GET /healthz", "Content-Length: 0\r\n", http.StatusOK},
		{"GET /healthz", "Content-Length: 1\r\n", http.StatusBadRequest},
		{"GET /healthz", "Transfer-Encoding: chunked\r\n", http.StatusBadRequest},
		{"OPTIONS *", "Content-Length: 1\r\n", http.StatusBadRequest},
	} {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.WriteString(conn, tc.request+" HTTP/1.1\r\nHost: x\r\n"+tc.header+"\r\n"); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Errorf("%s, %q: %v", tc.request, tc.header, err)
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s, %q: status %d; want %d", tc.request, tc.header, resp.StatusCode, tc.want)
		}
	}
}

// Proxies built on Go forward a bodyless GET from HTTP/3 with an unknown length.
func TestHTTPServer_H2CUnknownLength(t *testing.T) {
	mux := http.NewServeMux()
	health.Routes(mux, func() bool { return true }, metrics.New(), nil)
	addr := serve(t, newHTTPServer(AppConfig{SSE: sse.Defaults()}, mux))
	http2 := new(http.Protocols)
	http2.SetUnencryptedHTTP2(true)
	transport := &http.Transport{Protocols: http2}
	defer transport.CloseIdleConnections()
	pending, w := io.Pipe()
	defer w.Close()
	for name, body := range map[string]io.Reader{"empty": io.MultiReader(), "never sent": pending} {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/healthz", body)
		resp, err := transport.RoundTrip(req)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("%s: status %d; want 200", name, resp.StatusCode)
		}
	}
}

// Clients that ask and never read must not hold up the exit.
func TestHTTPServer_ClientNotReading_DoesNotDelayShutdown(t *testing.T) {
	mux := http.NewServeMux()
	health.Routes(mux, func() bool { return true }, metrics.New(), nil)
	cfg := AppConfig{SSE: sse.Defaults()}
	cfg.SSE.WriteTimeout = 200 * time.Millisecond
	srv := newHTTPServer(cfg, mux)
	conn, err := net.Dial("tcp", serve(t, srv))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.(*net.TCPConn).SetReadBuffer(4 << 10)
	go func() { _, _ = io.WriteString(conn, strings.Repeat("GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n", 2000)) }()
	time.Sleep(500 * time.Millisecond) // the socket buffers are full by now
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
}

// The deadline for an ordinary response must not end an opening that waits for
// the backend, over either protocol.
func TestHTTPServer_SlowBackendStillOpens(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(600 * time.Millisecond)
		_, _ = io.WriteString(w, `{"user_id":"u1","tables":{"users":["id"]},"initial_data":{"users":[]}}`)
	}))
	defer backend.Close()
	cfg := AppConfig{Auth: auth.Defaults(), SSE: sse.Defaults(), Limits: limits.Defaults()}
	cfg.Auth.BackendURL = backend.URL
	cfg.SSE.WriteTimeout = 200 * time.Millisecond
	reg, mux := metrics.New(), http.NewServeMux()
	sse.NewHandler(cfg.SSE, sse.Deps{
		Broadcaster: router.New(cfg.Router, router.Deps{Logger: zerolog.Nop(), Metrics: reg, Encoder: sse.NewEncoder(maxPayloadBytes)}),
		WAL:         connectedWAL{},
		Auth:        auth.New(cfg.Auth, auth.Deps{Logger: zerolog.Nop(), Metrics: reg}),
		Limits:      limits.New(cfg.Limits, limits.Deps{Logger: zerolog.Nop()}),
		Logger:      zerolog.Nop(),
		Metrics:     reg,
	}).Routes(mux)
	addr := serve(t, newHTTPServer(cfg, mux))

	http2 := new(http.Protocols)
	http2.SetUnencryptedHTTP2(true)
	for name, transport := range map[string]*http.Transport{"HTTP/1.1": {}, "h2c": {Protocols: http2}} {
		defer transport.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/sse/v1/users/42", nil)
		req.Header.Set("Authorization", "Bearer valid")
		resp, err := (&http.Client{Transport: transport}).Do(req)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		defer resp.Body.Close()
		buf := make([]byte, len("retry: 15000\n\nevent: initial_data"))
		if _, err := io.ReadFull(resp.Body, buf); err != nil || !strings.HasSuffix(string(buf), "initial_data") {
			t.Errorf("%s: %d, %q, %v; want the snapshot", name, resp.StatusCode, buf, err)
		}
	}
}
