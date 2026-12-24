package main

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// change is one transaction and the streams that must get it.
type change struct {
	sql  string
	args []any
	to   []*group
}

// feed writes transactions on a schedule. It does not wait for deliveries: a
// slow server must not slow the load down and look better for it.
type feed struct {
	rate  float64       // transactions/s; 0 = as fast as they go
	count int64         // 0 = until the step ends
	after time.Duration // the start, counted from the start of the step
	async bool          // synchronous_commit = off, for a burst faster than the disk
	tx    func(i int64) change
}

const feedConns = 48

// run returns how far behind the schedule the last transaction started.
func (f feed) run(ctx context.Context, dsn string) (late time.Duration, err error) {
	select {
	case <-time.After(f.after):
	case <-ctx.Done():
		return 0, nil
	}
	conns := feedConns
	if f.count > 0 {
		conns = int(min(f.count, feedConns))
	}
	var (
		wg      sync.WaitGroup
		next    atomic.Int64
		lastLag atomic.Int64
		once    sync.Once
	)
	work := func(conn *pgx.Conn, start time.Time) error {
		for {
			i := next.Add(1) - 1
			if f.count > 0 && i >= f.count {
				return nil
			}
			if f.rate > 0 {
				due := start.Add(time.Duration(float64(i) / f.rate * float64(time.Second)))
				select {
				case <-time.After(time.Until(due)):
				case <-ctx.Done():
					return nil
				}
				lastLag.Store(int64(time.Since(due)))
			} else if ctx.Err() != nil {
				return nil //nolint:nilerr // the step is over
			}
			c := f.tx(i)
			// Not cancelled in flight: whether it was committed would be unknown.
			if _, err := conn.Exec(context.WithoutCancel(ctx), c.sql, c.args...); err != nil {
				return err
			}
			for _, g := range c.to {
				g.sent.Add(1)
			}
		}
	}
	pool := make([]*pgx.Conn, conns)
	for i := range pool {
		if pool[i], err = pgx.Connect(ctx, dsn); err != nil {
			return 0, err
		}
		defer pool[i].Close(context.WithoutCancel(ctx)) //nolint:errcheck
		if f.async {
			if _, err := pool[i].Exec(ctx, "SET synchronous_commit = off"); err != nil {
				return 0, err
			}
		}
	}
	start := time.Now()
	for _, conn := range pool {
		wg.Go(func() {
			if e := work(conn, start); e != nil {
				once.Do(func() { err = e })
			}
		})
	}
	wg.Wait()
	return time.Duration(lastLag.Load()), err
}
