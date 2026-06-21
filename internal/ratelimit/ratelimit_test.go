package ratelimit

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestGate spins up a miniredis server (auto-closed when t ends) and returns
// both a Gate and the underlying miniredis instance for clock manipulation.
func newTestGate(t *testing.T) (*Gate, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return New(rdb), mr
}

// TestObserveSetsPauseFromRetryAfter: a 429 with Retry-After: 2 sets the key with ~2s TTL.
func TestObserveSetsPauseFromRetryAfter(t *testing.T) {
	g, mr := newTestGate(t)

	h := make(http.Header)
	h.Set("Retry-After", "2")
	resp := &http.Response{StatusCode: http.StatusTooManyRequests, Header: h}

	g.Observe(resp)

	ttl := mr.TTL(pauseKey)
	if ttl <= 0 {
		t.Fatalf("expected positive TTL for key %q, got %v", pauseKey, ttl)
	}
	// TTL should be ~2s (allow ±500ms for clock skew in the test)
	if ttl < 1500*time.Millisecond || ttl > 3*time.Second {
		t.Fatalf("TTL out of expected range [1.5s, 3s]: %v", ttl)
	}
}

// TestObserveNon429NoKey: a 200 response must NOT set the pause key.
func TestObserveNon429NoKey(t *testing.T) {
	g, mr := newTestGate(t)

	resp := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header)}
	g.Observe(resp)

	if mr.Exists(pauseKey) {
		t.Fatalf("expected key %q to be absent after 200 response", pauseKey)
	}
}

// TestObserveDefaultWhenHeaderMissing: 429 with no Retry-After uses defaultPause (~1s).
func TestObserveDefaultWhenHeaderMissing(t *testing.T) {
	g, mr := newTestGate(t)

	resp := &http.Response{StatusCode: http.StatusTooManyRequests, Header: make(http.Header)}
	g.Observe(resp)

	ttl := mr.TTL(pauseKey)
	if ttl <= 0 {
		t.Fatalf("expected positive TTL for key %q, got %v", pauseKey, ttl)
	}
	// TTL should be ~1s (defaultPause)
	if ttl < 500*time.Millisecond || ttl > 2*time.Second {
		t.Fatalf("TTL out of expected range [0.5s, 2s]: %v", ttl)
	}
}

// TestWaitReturnsImmediatelyWhenNoKey: no pause key → Wait returns nil quickly.
func TestWaitReturnsImmediatelyWhenNoKey(t *testing.T) {
	g, _ := newTestGate(t)

	ctx := context.Background()
	done := make(chan error, 1)
	go func() { done <- g.Wait(ctx) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected nil, got %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Wait did not return promptly when no key is set")
	}
}

// TestWaitBlocksUntilCleared: key set, Wait blocks, then FastForward past TTL, Wait returns.
func TestWaitBlocksUntilCleared(t *testing.T) {
	g, mr := newTestGate(t)

	// Set a short TTL directly via miniredis so we can advance the clock.
	mr.Set(pauseKey, "1")
	mr.SetTTL(pauseKey, 200*time.Millisecond)

	ctx := context.Background()
	done := make(chan error, 1)
	go func() { done <- g.Wait(ctx) }()

	// Give the goroutine a moment to start and reach its wait loop.
	time.Sleep(30 * time.Millisecond)

	// Assert that Wait has NOT yet returned — it must be blocking while the key exists.
	select {
	case err := <-done:
		t.Fatalf("Wait returned early (err=%v); expected it to block while paused", err)
	default:
	}

	// Advance miniredis clock past the TTL so PTTL returns -2 (key gone).
	mr.FastForward(300 * time.Millisecond)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected nil after key expired, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not unblock after key was cleared")
	}
}

// TestWaitHonorsContextCancel: key set far in the future; cancel context → Wait returns ctx error.
func TestWaitHonorsContextCancel(t *testing.T) {
	g, mr := newTestGate(t)

	// Set key with a long TTL (10 minutes) so Wait would block forever without cancel.
	mr.Set(pauseKey, "1")
	mr.SetTTL(pauseKey, 10*time.Minute)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- g.Wait(ctx) }()

	// Let the goroutine start and reach its wait loop.
	time.Sleep(30 * time.Millisecond)

	// Assert that Wait has NOT yet returned — it must be blocking while the key exists.
	select {
	case err := <-done:
		t.Fatalf("Wait returned early (err=%v); expected it to block while paused", err)
	default:
	}

	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected non-nil ctx error, got nil")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Wait did not return promptly after context cancel")
	}
}
