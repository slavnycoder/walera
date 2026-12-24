package app

import (
	"net"
	"syscall"
)

// tcpNotsentLowat is TCP_NOTSENT_LOWAT, which package syscall does not name.
const tcpNotsentLowat = 25

// maxUnsent is what the kernel may keep for a client beyond what is on its way.
const maxUnsent = 128 << 10

// limitUnsent makes writes to a client that has stopped reading block, so that
// the write deadline ends its stream. Without it the kernel buffers up to 4 MB.
// Unlike a small send buffer it does not slow a distant client down. Best
// effort: if the option cannot be set, the kernel buffers as before.
func limitUnsent(c net.Conn) {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	if raw, err := tc.SyscallConn(); err == nil {
		_ = raw.Control(func(fd uintptr) {
			_ = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpNotsentLowat, maxUnsent)
		})
	}
}
