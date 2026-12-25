package retry

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestHedgeControllerCancelsLoserAndSlashesP99(t *testing.T) {
	h := NewHedgeController(HedgeConfig{
		Percentile:         0.95,
		SampleWindow:       100,
		MinSamples:         10,
		InitialDelay:       15 * time.Millisecond,
		MinDelay:           8 * time.Millisecond,
		MaxDelay:           80 * time.Millisecond,
		MaxHedgeRatio:      0.05,
		BudgetWindow:       10 * time.Second,
		MinHedgesPerWindow: 1,
	})

	var loserObservedCancel atomic.Int64
	const totalReqs = 100
	latencies := make([]time.Duration, 0, totalReqs)

	for i := range totalReqs {
		start := time.Now()
		var reqAttempt atomic.Int32
		val, _, err := DoHedged(context.Background(), h, func(ctx context.Context) (string, error) {
			attempt := reqAttempt.Add(1)
			// 4% primary stragglers (1 in 25 requests hits a 140ms slow shard on its primary attempt);
			// secondary hedged replica runs on a healthy 3ms node.
			delay := 3 * time.Millisecond
			if attempt == 1 && (i+1)%25 == 0 {
				delay = 140 * time.Millisecond
			}
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				loserObservedCancel.Add(1)
				return "", ctx.Err()
			case <-timer.C:
				return "ok", nil
			}
		})
		if err != nil || val != "ok" {
			t.Fatalf("unexpected hedged error: val=%q err=%v", val, err)
		}
		latencies = append(latencies, time.Since(start))
	}

	// Give cancelled loser goroutines a brief moment to increment counter.
	time.Sleep(15 * time.Millisecond)

	slices.Sort(latencies)
	p99 := latencies[int(float64(len(latencies))*0.99)-1]
	snap := h.Snapshot()

	if p99 >= 80*time.Millisecond {
		t.Fatalf("expected hedged p99 < 80ms (straggler is 140ms), got %v", p99)
	}
	if snap.ExtraLoadRatio > 0.06 {
		t.Fatalf("expected extra hedged load <= 5-6%%, got %.2f%%", snap.ExtraLoadRatio*100)
	}
	if snap.HedgeWins == 0 {
		t.Fatal("expected at least one hedge win on stragglers")
	}
	if loserObservedCancel.Load() == 0 {
		t.Fatal("expected slower in-flight straggler context to be cancelled immediately")
	}
}

func TestHedgeControllerFallsBackWhenOneBranchErrors(t *testing.T) {
	h := NewHedgeController(HedgeConfig{
		InitialDelay:       10 * time.Millisecond,
		MinDelay:           5 * time.Millisecond,
		MaxHedgeRatio:      0.50,
		MinHedgesPerWindow: 2,
	})

	var calls atomic.Int32
	val, outcome, err := DoHedged(context.Background(), h, func(ctx context.Context) (int, error) {
		c := calls.Add(1)
		if c == 1 {
			// Primary is slow AND ultimately fails.
			time.Sleep(25 * time.Millisecond)
			return 0, errors.New("primary backend error")
		}
		// Secondary hedge succeeds fast.
		time.Sleep(3 * time.Millisecond)
		return 42, nil
	})
	if err != nil {
		t.Fatalf("expected hedge to rescue failing primary, got err=%v", err)
	}
	if val != 42 || outcome.Winner != "hedge" || !outcome.LoserCancelled {
		t.Fatalf("unexpected outcome: val=%d outcome=%+v", val, outcome)
	}
}

func BenchmarkHedgeFastPath(b *testing.B) {
	h := NewHedgeController(HedgeConfig{
		InitialDelay: 25 * time.Millisecond,
		MinDelay:     10 * time.Millisecond,
	})
	ctx := context.Background()
	b.ResetTimer()
	for b.Loop() {
		_, _ = h.Do(ctx, func(_ context.Context) error {
			return nil
		})
	}
}
