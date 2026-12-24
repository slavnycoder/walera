//go:build linux

package app

import (
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/walera/walera/internal/sse"
)

// The kernel would take megabytes for a client that has gone to sleep, and
// hide from the write deadline that nobody reads.
func TestHTTPServer_StalledClientHoldsLittleMemory(t *testing.T) {
	const read = 20 << 20 // enough for the kernel to trust the client
	wrote := make(chan int, 1)
	cfg := AppConfig{SSE: sse.Defaults()}
	srv := newHTTPServer(cfg, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		rc := http.NewResponseController(w)
		w.Header().Set("Transfer-Encoding", "identity")
		frame, n := make([]byte, 1<<10), 0
		for {
			timeout := 500 * time.Millisecond
			if n < read { // the client still reads, though perhaps on a busy machine
				timeout = 10 * time.Second
			}
			_ = rc.SetWriteDeadline(time.Now().Add(timeout))
			if _, err := w.Write(frame); err != nil {
				break
			}
			if rc.Flush() != nil {
				break
			}
			n += len(frame)
		}
		wrote <- n
	}))
	conn, err := net.Dial("tcp", serve(t, srv))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.(*net.TCPConn).SetReadBuffer(64 << 10) // what the client's side holds is not the server's memory
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := io.CopyN(io.Discard, conn, read); err != nil {
		t.Fatal(err)
	}
	if held := <-wrote - read; held > 1<<20 {
		t.Errorf("%d KB were written for a client that does not read, want under 1024", held>>10)
	}
}
