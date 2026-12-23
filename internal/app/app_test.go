package app

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func untilDone(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestApp_Run_ReturnsTheFirstFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("boom")
		others := make(chan struct{})
		a := &App{runs: []func(context.Context) error{
			func(context.Context) error { time.Sleep(time.Second); return boom },
			func(ctx context.Context) error { defer close(others); return untilDone(ctx) },
		}}
		if err := a.Run(t.Context()); !errors.Is(err, boom) {
			t.Errorf("Run = %v, want %v", err, boom)
		}
		<-others // stopped too: synctest reports a deadlock otherwise
	})
}

func TestApp_Run_SignalIsNotAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		a := &App{runs: []func(context.Context) error{untilDone, untilDone}}
		if err := a.Run(ctx); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	})
}
