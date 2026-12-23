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

func TestHTTPServerConstructors(t *testing.T) {
	cfg := AppConfig{}
	cfg.HTTP.Addr = "127.0.0.1:0"
	cfg.HTTP.MaxHeaderBytes = 12345
	cfg.HTTP.H2CEnabled = true

	main := newMainHTTPServer(cfg, http.NewServeMux(), zerolog.Nop())
	if main.Addr != cfg.HTTP.Addr || main.MaxHeaderBytes != cfg.HTTP.MaxHeaderBytes || main.Protocols == nil {
		t.Fatalf("main server = addr %q maxHeader %d protocols %v", main.Addr, main.MaxHeaderBytes, main.Protocols)
	}

	cfg.HTTP.H2CEnabled = false
	plain := newMainHTTPServer(cfg, http.NewServeMux(), zerolog.Nop())
	if plain.Protocols != nil {
		t.Fatalf("plain protocols = %v, want nil", plain.Protocols)
	}
}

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

// streamServer is the main server without PostgreSQL behind it.
func streamServer(cfg AppConfig) (*http.Server, *limits.Limits) {
	reg := metrics.New()
	lim := limits.New(cfg.Limits, limits.Deps{Logger: zerolog.Nop()})
	enc := sse.NewEncoder(cfg.HTTP.MaxPayloadBytes)
	mux := http.NewServeMux()
	sse.NewHandler(sse.Config{
		HeartbeatInterval: cfg.Router.HeartbeatInterval,
		MaxPayloadBytes:   cfg.HTTP.MaxPayloadBytes,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		Router:            cfg.Router,
		Auth:              cfg.Auth,
	}, sse.Deps{
		Broadcaster: router.New(cfg.Router, router.Deps{Logger: zerolog.Nop(), Metrics: reg, Encoder: enc}),
		WAL:         connectedWAL{},
		Auth:        sse.AuthDeps{Client: auth.New(cfg.Auth, auth.Deps{Logger: zerolog.Nop(), Metrics: reg})},
		Limits:      lim,
		Logger:      zerolog.Nop(),
		Metrics:     reg,
	}).Routes(mux)
	return newMainHTTPServer(cfg, mux, zerolog.Nop()), lim
}

func TestMainHTTPServer_H2CClientNotReading_ReleasesGlobalSlot(t *testing.T) {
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

			cfg := newSingletonTestConfig(t)
			cfg.HTTP.H2CEnabled = true
			cfg.HTTP.WriteTimeout = 300 * time.Millisecond
			cfg.Auth.BackendURL = backend.URL
			cfg.Auth.OpenTimeout = 5 * time.Second
			cfg.Limits.GlobalConcurrent = 1
			cfg.Limits.PerUserConcurrentMax = 1
			cfg.Limits.OpeningMax = 1
			cfg.Limits.OpenWait = time.Second
			srv, lim := streamServer(*cfg)
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = srv.Serve(ln) }()
			defer srv.Close()

			conn, err := net.Dial("tcp", ln.Addr().String())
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
