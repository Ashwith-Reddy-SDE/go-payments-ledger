package payments

import (
	"testing"
	"time"
)

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	b := NewBackoff(100*time.Millisecond, 2*time.Second, 42)
	for attempt, ceiling := range map[int]time.Duration{
		1:  100 * time.Millisecond,
		2:  200 * time.Millisecond,
		3:  400 * time.Millisecond,
		5:  1600 * time.Millisecond,
		6:  2 * time.Second, // capped
		60: 2 * time.Second,
	} {
		for i := 0; i < 100; i++ {
			d := b.Delay(attempt)
			if d < ceiling/2 || d > ceiling {
				t.Fatalf("Delay(%d) = %v, want between %v and %v", attempt, d, ceiling/2, ceiling)
			}
		}
	}
}
