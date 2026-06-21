package queue

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestEventJSONRoundTrip(t *testing.T) {
	e := Event{Type: "user", GID: "1", RunID: "R"}

	b, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal error: %v", err)
	}

	want := `{"type":"user","gid":"1","run_id":"R"}`
	if string(b) != want {
		t.Errorf("marshal: got %q, want %q", string(b), want)
	}

	var got Event
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatalf("unmarshal error: %v", err)
	}
	if got != e {
		t.Errorf("unmarshal: got %+v, want %+v", got, e)
	}
}

func TestRetryDecision(t *testing.T) {
	retryableErr := errors.New("some transient error")

	cases := []struct {
		name       string
		count      int
		max        int
		err        error
		wantAction string
		wantCount  int
	}{
		{
			name:       "count < max, retryable -> retry",
			count:      0,
			max:        3,
			err:        retryableErr,
			wantAction: "retry",
			wantCount:  1,
		},
		{
			name:       "count == max -> dlq",
			count:      3,
			max:        3,
			err:        retryableErr,
			wantAction: "dlq",
			wantCount:  3,
		},
		{
			name:       "count > max -> dlq",
			count:      5,
			max:        3,
			err:        retryableErr,
			wantAction: "dlq",
			wantCount:  5,
		},
		{
			name:       "ErrNonRetryable at count < max -> dlq",
			count:      0,
			max:        3,
			err:        ErrNonRetryable,
			wantAction: "dlq",
			wantCount:  0,
		},
		{
			name:       "wrapped ErrNonRetryable at count < max -> dlq",
			count:      1,
			max:        3,
			err:        errors.Join(ErrNonRetryable, errors.New("extra")),
			wantAction: "dlq",
			wantCount:  1,
		},
		{
			name:       "count==max-1 (one before max), retryable -> retry",
			count:      2,
			max:        3,
			err:        retryableErr,
			wantAction: "retry",
			wantCount:  3,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			action, newCount := retryDecision(tc.count, tc.max, tc.err)
			if action != tc.wantAction {
				t.Errorf("action: got %q, want %q", action, tc.wantAction)
			}
			if newCount != tc.wantCount {
				t.Errorf("newCount: got %d, want %d", newCount, tc.wantCount)
			}
		})
	}
}
