package payments

import (
	"math/rand"
	"sync"
	"time"
)

// Backoff spaces out retries: Base, 2×Base, 4×Base and so on up to Max, each
// with random jitter so that many failed payments don't retry in lockstep.
type Backoff struct {
	Base time.Duration
	Max  time.Duration

	mu  sync.Mutex
	rnd *rand.Rand
}

// NewBackoff returns a Backoff with its own random source.
func NewBackoff(base, max time.Duration, seed int64) *Backoff {
	return &Backoff{Base: base, Max: max, rnd: rand.New(rand.NewSource(seed))}
}

// Delay returns how long to wait before retry number attempt (1, 2, 3...).
// The result is between half and all of the exponential delay.
func (b *Backoff) Delay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := b.Max
	if shift := attempt - 1; shift < 30 {
		if exp := b.Base << shift; exp < b.Max {
			d = exp
		}
	}
	b.mu.Lock()
	jitter := time.Duration(b.rnd.Int63n(int64(d)/2 + 1))
	b.mu.Unlock()
	return d/2 + jitter
}
