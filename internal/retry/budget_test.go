package retry

import (
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

func TestBudgetStrictlyCapsRetryAmplificationAt10Percent(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	b := NewBudget(BudgetConfig{
		Window:              10 * time.Second,
		Buckets:             20,
		MaxRetryRatio:       0.10,
		MinRetriesPerWindow: 2,
		Clock:               func() time.Time { return now },
	})

	const totalRequests = 1000
	allowed := 0
	denied := 0

	// Simulate 100% outage where every request attempts 3 retries (3000 retry attempts).
	for range totalRequests {
		b.RecordRequest()
		for range 3 {
			if b.AllowRetry() {
				allowed++
			} else {
				denied++
			}
		}
	}

	ratio := float64(allowed) / float64(totalRequests)
	if ratio > 0.10 {
		t.Fatalf("retry budget exceeded 10%% cap: allowed=%d / %d (%.2f%%)", allowed, totalRequests, ratio*100)
	}
	if allowed != 100 {
		t.Fatalf("expected exactly 100 retries allowed for 1000 requests at 10%%, got %d", allowed)
	}
	if denied != 2900 {
		t.Fatalf("expected 2900 retries denied, got %d", denied)
	}

	snap := b.Snapshot()
	if snap.OverallRetryRatio > 0.10 {
		t.Fatalf("snapshot overall ratio exceeded 0.10: %.4f", snap.OverallRetryRatio)
	}
}

func TestBudgetSlidingWindowExpiration(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	b := NewBudget(BudgetConfig{
		Window:              5 * time.Second,
		Buckets:             10,
		MaxRetryRatio:       0.10,
		DisableMinAllowance: true,
		Clock:               func() time.Time { return now },
	})

	for range 50 {
		b.RecordRequest()
	}
	// Consume all 5 allowed retries (10% of 50).
	for i := range 5 {
		if !b.AllowRetry() {
			t.Fatalf("expected retry #%d to be allowed", i+1)
		}
	}
	if b.AllowRetry() {
		t.Fatal("expected 6th retry to be denied")
	}

	// Advance past full sliding window: old buckets expire cleanly.
	now = now.Add(6 * time.Second)
	snap := b.Snapshot()
	if snap.WindowRequests != 0 || snap.WindowRetries != 0 {
		t.Fatalf("expected empty sliding window after expiry, got req=%d ret=%d",
			snap.WindowRequests, snap.WindowRetries)
	}

	// New traffic grants fresh 10% budget.
	for range 20 {
		b.RecordRequest()
	}
	if !b.AllowRetry() || !b.AllowRetry() {
		t.Fatal("expected 2 retries allowed for 20 fresh requests")
	}
	if b.AllowRetry() {
		t.Fatal("expected 3rd retry denied")
	}
}

func TestBudgetConcurrentSafety(t *testing.T) {
	b := NewBudget(BudgetConfig{
		Window:              5 * time.Second,
		Buckets:             10,
		MaxRetryRatio:       0.10,
		DisableMinAllowance: true,
	})

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				b.RecordRequest()
				b.AllowRetry()
				b.AllowRetry()
			}
		}()
	}
	wg.Wait()

	snap := b.Snapshot()
	if snap.TotalRequests != 1600 {
		t.Fatalf("expected 1600 total requests, got %d", snap.TotalRequests)
	}
	if snap.OverallRetryRatio > 0.10 {
		t.Fatalf("concurrent retry ratio exceeded 10%%: %.4f", snap.OverallRetryRatio)
	}
}

func TestFullJitterBackoffBoundsAndOverflow(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 123))
	base := 10 * time.Millisecond
	capDelay := 100 * time.Millisecond

	for attempt := range 10 {
		expectedCeil := base << attempt
		if expectedCeil > capDelay || attempt > 6 {
			expectedCeil = capDelay
		}
		var maxSeen time.Duration
		for range 100 {
			d := FullJitterBackoffWithRand(attempt, base, capDelay, rng)
			if d < 0 || d > expectedCeil {
				t.Fatalf("attempt %d: backoff %v outside [0, %v]", attempt, d, expectedCeil)
			}
			if d > maxSeen {
				maxSeen = d
			}
		}
		if maxSeen == 0 {
			t.Fatalf("attempt %d: expected jitter spread > 0", attempt)
		}
	}

	// Overflow protection for extreme attempt counts.
	extreme := FullJitterBackoffWithRand(120, base, capDelay, rng)
	if extreme < 0 || extreme > capDelay {
		t.Fatalf("extreme attempt overflowed bounds: %v > %v", extreme, capDelay)
	}
}

func BenchmarkRetryBudgetAllow(b *testing.B) {
	budget := NewBudget(BudgetConfig{
		Window:        10 * time.Second,
		Buckets:       20,
		MaxRetryRatio: 0.10,
	})
	b.ResetTimer()
	for b.Loop() {
		budget.RecordRequest()
		budget.AllowRetry()
	}
}
