//go:build linux

package main

import (
	"net"
	"testing"
)

func TestPortsFree(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if portsFree(ln.Addr().String()) == nil {
		t.Error("a taken port is free")
	}
	_ = ln.Close()
	if err := portsFree(ln.Addr().String()); err != nil {
		t.Errorf("a free port: %v", err)
	}
}

func TestChoose(t *testing.T) {
	if got, err := choose("own-row,idle"); err != nil || len(got) != 2 || got[0].name != "own-row" {
		t.Errorf("got %v, %v", got, err)
	}
	if _, err := choose("own-rwo"); err == nil {
		t.Error("a typo is accepted")
	}
	if got, _ := choose(""); len(got) != len(scenarios) {
		t.Errorf("got %d scenarios, want all", len(got))
	}
}
