package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// group is a set of streams that must get the same transactions.
type group struct{ sent atomic.Int64 }

// stream is one simulated client.
type stream struct {
	channel string // orders/42 or orders/all
	user    string // also the token
	h2      bool
	slow    bool // reads the headers and nothing more

	// What it must get: every transaction of the group, or, when it reconnects,
	// every version of its row since the snapshot. Neither is checked if unset.
	group *group
	row   int64

	got    atomic.Int64
	cancel context.CancelFunc
	done   chan struct{}

	mu       sync.Mutex
	snapshot int64 // the row's version in the snapshot
	version  int64 // and in the last frame, 0 before the first
}

// seen checks a version against the ones before it. A change may be in the
// snapshot and in the stream, so the first frame may be older than the snapshot.
func (s *stream) seen(event string, version int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if event == "initial_data" {
		s.snapshot, s.version = version, 0
		return nil
	}
	last := s.version
	s.version = version
	if last == 0 && version > s.snapshot+1 || last != 0 && version != last+1 {
		return errors.New("a version is missing or repeated")
	}
	return nil
}

func (s *stream) current() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return max(s.snapshot, s.version)
}

// clients opens streams and collects what they saw.
type clients struct {
	addr string
	h2   *http.Client

	latency histogram // commit to arrival, for commits within the window
	opening histogram // request to headers
	from    atomic.Int64
	to      atomic.Int64 // Unix ns
	frames  atomic.Int64 // within the window
	bytes   atomic.Int64 // within the window, of table and row frames

	nextIP atomic.Int64

	mu       sync.Mutex
	problems map[string]int
}

func newClients(addr string) *clients {
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	return &clients{
		addr: addr, problems: make(map[string]int),
		h2: &http.Client{Transport: &http.Transport{Protocols: p}},
	}
}

func (c *clients) problem(what string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.problems[what]++
}

func (c *clients) snapshotProblems() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.problems))
	for k, v := range c.problems {
		out[k] = v
	}
	return out
}

// open returns once the stream is accepted; it is read in the background until
// close. A stream that ends earlier is a problem.
func (c *clients) open(ctx context.Context, s *stream) error {
	ctx, cancel := context.WithCancel(ctx)
	start := time.Now()
	connect := c.connect
	if s.h2 {
		connect = c.connectH2
	}
	body, err := connect(ctx, s)
	if err != nil {
		cancel()
		return err
	}
	c.opening.add(time.Since(start))
	s.cancel, s.done = cancel, make(chan struct{})
	go func() {
		defer close(s.done)
		defer body.Close()
		if s.slow {
			<-ctx.Done()
			return
		}
		err := c.read(body, s)
		if ctx.Err() == nil {
			c.problem(fmt.Sprintf("stream ended: %v", err))
		}
	}()
	return nil
}

func (s *stream) close() {
	if s.cancel != nil {
		s.cancel()
		<-s.done
	}
}

type connBody struct {
	io.Reader
	conn net.Conn
	stop func() bool
}

func (b *connBody) Close() error { b.stop(); return b.conn.Close() }

// connect speaks HTTP/1.1 over a bare connection: net/http would need three
// goroutines a stream, and the stand must stay cheaper than the server.
func (c *clients) connect(ctx context.Context, s *stream) (io.ReadCloser, error) {
	// One address has ports for only 28,000 connections.
	ip := net.IPv4(127, 0, 0, byte(2+c.nextIP.Add(1)%8))
	d := net.Dialer{LocalAddr: &net.TCPAddr{IP: ip}, Timeout: 20 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	fail := func(err error) (io.ReadCloser, error) {
		stop()
		conn.Close()
		return nil, err
	}
	if s.slow {
		_ = conn.(*net.TCPConn).SetReadBuffer(4 << 10)
	}
	_, err = fmt.Fprintf(conn, "GET /sse/v1/%s HTTP/1.1\r\nHost: bench\r\nAuthorization: Bearer %s\r\n\r\n", s.channel, s.user)
	if err != nil {
		return fail(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	r := bufio.NewReaderSize(conn, readBuffer)
	resp, err := http.ReadResponse(r, nil)
	if err != nil {
		return fail(err)
	}
	if resp.StatusCode != http.StatusOK {
		return fail(fmt.Errorf("status %d", resp.StatusCode))
	}
	_ = conn.SetReadDeadline(time.Time{})
	return &connBody{Reader: r, conn: conn, stop: stop}, nil
}

func (c *clients) connectH2(ctx context.Context, s *stream) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+c.addr+"/sse/v1/"+s.channel, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+s.user)
	resp, err := c.h2.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	return resp.Body, nil
}

const readBuffer = 4 << 10

// read returns the reason the stream ended.
func (c *clients) read(body io.Reader, s *stream) error {
	r, ok := body.(*connBody)
	var br *bufio.Reader
	if ok {
		br = r.Reader.(*bufio.Reader)
	} else {
		br = bufio.NewReaderSize(body, readBuffer)
	}
	var end error
	err := readFrames(br, func(event string, head []byte, size int) {
		switch event {
		case "error", "shutdown":
			end = fmt.Errorf("%s %s", event, head)
			return
		case "tx":
			c.arrived(head, size)
			s.got.Add(1)
		}
		if s.row != 0 && (event == "tx" || event == "initial_data") {
			version, ok := number(head, `"version":`)
			if !ok {
				c.problem("a frame without a version")
			} else if err := s.seen(event, version); err != nil {
				c.problem(err.Error())
			}
		}
	})
	if end != nil {
		return end
	}
	return err
}

func (c *clients) arrived(head []byte, size int) {
	now := time.Now()
	_, rest, ok := bytes.Cut(head, []byte(`"commit_ts":"`))
	stamp, _, ok2 := bytes.Cut(rest, []byte(`"`))
	committed, err := time.Parse(time.RFC3339Nano, string(stamp))
	if !ok || !ok2 || err != nil {
		c.problem("a frame without commit_ts")
		return
	}
	at := committed.UnixNano()
	if from, to := c.from.Load(), c.to.Load(); from == 0 || at < from || to != 0 && at >= to {
		return
	}
	c.latency.add(now.Sub(committed))
	c.frames.Add(1)
	c.bytes.Add(int64(size))
}

func number(head []byte, key string) (int64, bool) {
	_, rest, ok := bytes.Cut(head, []byte(key))
	if !ok {
		return 0, false
	}
	n := 0
	for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
		n++
	}
	v, err := strconv.ParseInt(string(rest[:n]), 10, 64)
	return v, err == nil
}

// readFrames calls onFrame at the end of each frame's data line, with the start
// of the data, as much as fits the buffer, and its full size.
func readFrames(r *bufio.Reader, onFrame func(event string, head []byte, size int)) error {
	event := ""
	head := make([]byte, 0, readBuffer)
	for {
		size, tooLong := 0, true
		head = head[:0]
		for tooLong {
			part, err := r.ReadSlice('\n')
			tooLong = errors.Is(err, bufio.ErrBufferFull)
			if err != nil && !tooLong {
				return err
			}
			size += len(part)
			if len(head) == 0 {
				head = append(head, part...)
			}
		}
		if name, ok := bytes.CutPrefix(head, []byte("event: ")); ok {
			event = eventName(bytes.TrimSpace(name))
		} else if data, ok := bytes.CutPrefix(head, []byte("data: ")); ok {
			onFrame(event, bytes.TrimSuffix(data, []byte("\n")), size)
		}
	}
}

// eventName spares an allocation for each frame.
func eventName(b []byte) string {
	if string(b) == "tx" {
		return "tx"
	}
	return string(b)
}
