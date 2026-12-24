package app

import (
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
	addr := serve(t, newHTTPServer(AppConfig{}, http.NotFoundHandler()))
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
