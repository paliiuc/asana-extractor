package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunLoopRunsOnceWhenIntervalZero(t *testing.T) {
	var calls int32
	run := func(ctx context.Context) error {
		atomic.AddInt32(&calls, 1)
		return nil
	}
	if err := runLoop(context.Background(), 0, run); err != nil {
		t.Fatalf("runLoop: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Errorf("calls = %d, want 1", got)
	}
}

func TestRunLoopRepeatsUntilContextCancelled(t *testing.T) {
	var calls int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := func(ctx context.Context) error {
		if atomic.AddInt32(&calls, 1) >= 3 {
			cancel()
		}
		return nil
	}
	if err := runLoop(ctx, time.Millisecond, run); err != nil {
		t.Fatalf("runLoop: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got < 3 {
		t.Errorf("calls = %d, want >= 3 (ran immediately then ticked)", got)
	}
}

func TestRunLoopReturnsRunError(t *testing.T) {
	wantErr := errors.New("boom")
	run := func(ctx context.Context) error { return wantErr }
	if err := runLoop(context.Background(), time.Millisecond, run); !errors.Is(err, wantErr) {
		t.Fatalf("runLoop err = %v, want %v", err, wantErr)
	}
}
