package engine

import (
	"context"
	"sync"
	"time"
)

// tokenBucket is a reservation-based token bucket that supports arbitrary batch
// sizes (including n > ratePerSec) without rejecting large batches.
type tokenBucket struct {
	mu         sync.Mutex
	ratePerSec float64
	burst      float64
	tokens     float64
	lastRefill time.Time
}

func newTokenBucket(ratePerSec int64) *tokenBucket {
	if ratePerSec <= 0 {
		return nil
	}
	r := float64(ratePerSec)
	return &tokenBucket{
		ratePerSec: r,
		burst:      r, // allow up to 1s burst
		tokens:     r,
		lastRefill: time.Now(),
	}
}

// Wait blocks until n tokens are available or ctx is cancelled.
func (tb *tokenBucket) Wait(ctx context.Context, n int64) error {
	if tb == nil || n <= 0 {
		return nil
	}

	tb.mu.Lock()
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill).Seconds()
	if elapsed > 0 {
		tb.tokens += elapsed * tb.ratePerSec
		if tb.tokens > tb.burst {
			tb.tokens = tb.burst
		}
		tb.lastRefill = now
	}
	tb.tokens -= float64(n)
	var waitDur time.Duration
	if tb.tokens < 0 {
		waitDur = time.Duration((-tb.tokens / tb.ratePerSec) * float64(time.Second))
	}
	tb.mu.Unlock()

	if waitDur <= 0 {
		return nil
	}

	timer := time.NewTimer(waitDur)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type speedLimiter struct {
	byteBucket   *tokenBucket
	recordBucket *tokenBucket
}

func newSpeedLimiter(bytePerSec, recordPerSec int64) *speedLimiter {
	if bytePerSec <= 0 && recordPerSec <= 0 {
		return nil
	}
	return &speedLimiter{
		byteBucket:   newTokenBucket(bytePerSec),
		recordBucket: newTokenBucket(recordPerSec),
	}
}

func (l *speedLimiter) Wait(ctx context.Context, rows, bytes int64) error {
	if l == nil {
		return nil
	}
	if err := l.recordBucket.Wait(ctx, rows); err != nil {
		return err
	}
	return l.byteBucket.Wait(ctx, bytes)
}
