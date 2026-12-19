// Package clocktest is a manual clock for tests of the resilience package and
// of the code that uses it.
package clocktest

import (
	"context"
	"sync"
	"time"
)

// Clock stands still until it is moved. Sleep does not wait: it moves the
// clock forward by the requested time and records it, so a test sees what the
// code under test would have waited for.
type Clock struct {
	mu     sync.Mutex
	now    time.Time
	sleeps []time.Duration
	frozen bool
}

// New starts the clock at start.
func New(start time.Time) *Clock { return &Clock{now: start} }

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *Clock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sleeps = append(c.sleeps, d)
	if d > 0 && !c.frozen {
		c.now = c.now.Add(d)
	}
	return nil
}

// Freeze makes Sleep stop moving the clock. It models callers that sleep at
// the same time: each of them started from the same instant.
func (c *Clock) Freeze() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frozen = true
}

// Sleeps returns every duration Sleep was asked for, in order.
func (c *Clock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}
