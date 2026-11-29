package ratelimit

import (
	"math"
	"testing"
	"time"
)

func TestRetryAfterSecondsRoundsUp(t *testing.T) {
	for delay, want := range map[time.Duration]int64{-1: 0, 0: 0, 1: 1, time.Second: 1, time.Second + 1: 2, time.Duration(math.MaxInt64): 9223372037} {
		if got := (Decision{RetryAfter: delay}).RetryAfterSeconds(); got != want {
			t.Errorf("RetryAfterSeconds(%v) = %d, want %d", delay, got, want)
		}
	}
}
