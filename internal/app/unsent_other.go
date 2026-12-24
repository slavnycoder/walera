//go:build !linux

package app

import "net"

func limitUnsent(net.Conn) {}
