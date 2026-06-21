// Package ratelimit provides a Redis-backed distributed rate-limit gate.
// When any worker observes a 429 response, it sets a shared Redis key so all
// workers' Wait calls block until the key's TTL elapses.
package ratelimit

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/paliiuc/asana-extractor/internal/asana"
)

// Compile-time assertion: *Gate must satisfy asana.Limiter.
var _ asana.Limiter = (*Gate)(nil)

const pauseKey = "asana:ratelimit:paused-until"
const defaultPause = time.Second

// Gate is a Redis-backed distributed rate-limit gate. It is safe for concurrent use.
type Gate struct {
	rdb *redis.Client
}

// New returns a new Gate backed by rdb.
func New(rdb *redis.Client) *Gate { return &Gate{rdb: rdb} }

// Observe records a 429 response by setting a shared Redis pause key.
// It is a no-op for any other status code or a nil response.
// Observe has no ctx parameter to match the asana.Limiter signature;
// it uses context.Background() for the best-effort Redis SET.
func (g *Gate) Observe(resp *http.Response) {
	if resp == nil || resp.StatusCode != http.StatusTooManyRequests {
		return
	}
	ttl := defaultPause
	if v := resp.Header.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && secs > 0 {
			ttl = time.Duration(secs) * time.Second
		}
	}
	until := time.Now().Add(ttl).UnixMilli()
	// best-effort; last 429 wins; errors ignored (fire-and-forget).
	g.rdb.Set(context.Background(), pauseKey, until, ttl)
}

// Wait blocks until the shared pause key is gone (or has no expiry), then returns nil.
// If ctx is cancelled, Wait returns ctx.Err() promptly.
// Real Redis connection errors are returned so the caller can exit and be restarted;
// a missing key (PTTL == -2) is not an error.
func (g *Gate) Wait(ctx context.Context) error {
	for {
		pttl, err := g.rdb.PTTL(ctx, pauseKey).Result()
		if err != nil {
			return err // real connection error; let caller handle it
		}
		// pttl == -2: key does not exist; pttl == -1: key has no expiry.
		// Either way there is no active pause.
		if pttl <= 0 {
			return nil
		}
		// Sleep min(pttl, 1s) so we re-check at least every second,
		// but also respect context cancellation.
		sleep := pttl
		if sleep > time.Second {
			sleep = time.Second
		}
		t := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}
