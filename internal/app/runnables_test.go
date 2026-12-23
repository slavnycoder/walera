package app

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/wal"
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

func TestBuildRunnablesRunnableClosures(t *testing.T) {
	cfg := newSingletonTestConfig(t)
	a, cleanup, err := InitializeApp(*cfg, zerolog.Nop(), nil)
	if err != nil {
		t.Fatalf("InitializeApp: %v", err)
	}
	defer cleanup()

	closedTx := make(chan wal.Tx)
	close(closedTx)
	a.TxCh = closedTx
	a.HTTPServer = &http.Server{Addr: "127.0.0.1:0"}

	cancelCalls := 0
	a.cancel = func() { cancelCalls++ }

	runs := buildRunnables(a)
	byName := make(map[string]Runnable, len(runs))
	for _, r := range runs {
		byName[r.Name] = r
		if r.OnError != nil {
			r.OnError(errors.New("boom"))
		}
	}
	if cancelCalls != 3 {
		t.Fatalf("cancelCalls = %d, want 3", cancelCalls)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ingest, ok := byName["router-ingest"]
	if !ok {
		t.Fatal("missing runnable router-ingest")
	}
	_ = ingest.Run(ctx)

	runServerRunnable(t, byName["http-server"], a.HTTPServer)
}

func runServerRunnable(t *testing.T, r Runnable, srv *http.Server) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- r.Run(context.Background()) }()
	time.Sleep(20 * time.Millisecond)
	_ = srv.Shutdown(context.Background())
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s Run: %v", r.Name, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not stop", r.Name)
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
			a, cleanup, err := InitializeApp(*cfg, zerolog.Nop(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = a.HTTPServer.Serve(ln) }()
			defer a.HTTPServer.Close()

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
			for deadline := time.Now().Add(5 * time.Second); !a.Limits.AcquireGlobal(); time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("a client that never reads still holds the global slot")
				}
			}
		})
	}
}
