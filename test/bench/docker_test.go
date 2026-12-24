//go:build linux

package main

import (
	"context"
	"testing"
)

func TestState_Interrupted(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if died, err := (&container{id: "none"}).state(ctx); err == nil || died != "" {
		t.Errorf("got %q, %v; want an error, Walera is not dead", died, err)
	}
}
