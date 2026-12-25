package limiter

import (
	"sync"
	"testing"
	"time"
)

func TestGradient2ShrinksUnderRTTInflation(t *testing.T) {
	g := NewGradient2(Gradient2Config{
		InitialLimit:     24,
		MinLimit:         4,
		MaxLimit:         100,
		Smoothing:        0.25,
		ShortWindowAlpha: 0.5,
		LongWindowSize:   100,
		Tolerance:        1.0,
	})

	// Establish clean baseline RTT (~5ms) while operating near capacity.
	for range 30 {
		leases := make([]*Lease, 0, 14)
		for range 14 {
			if l, ok := g.TryAcquire(); ok {
				leases = append(leases, l)
			}
		}
		for _, l := range leases {
			l.OnSuccess(5 * time.Millisecond)
		}
	}

	healthyLimit := g.Limit()
	if healthyLimit < 24 {
		t.Fatalf("expected healthy limit >= 24, got %d", healthyLimit)
	}

	// Simulate severe queueing RTT inflation (5ms -> 80ms).
	for range 30 {
		l, ok := g.TryAcquire()
		if !ok {
			t.Fatal("expected acquire to succeed with 0 in-flight")
		}
		l.OnSuccess(80 * time.Millisecond)
	}

	snap := g.Snapshot()
	if snap.Limit >= healthyLimit {
		t.Fatalf("expected limit to shrink under 16x RTT inflation: healthy=%d, after=%d", healthyLimit, snap.Limit)
	}
	if snap.Gradient >= 0.7 {
		t.Fatalf("expected gradient to drop sharply under RTT inflation, got %.3f", snap.Gradient)
	}
	if snap.Limit < 4 {
		t.Fatalf("limit must never fall below MinLimit(4), got %d", snap.Limit)
	}
}

func TestGradient2GrowsUnderCleanRTTAndRecovers(t *testing.T) {
	g := NewGradient2(Gradient2Config{
		InitialLimit:     10,
		MinLimit:         4,
		MaxLimit:         40,
		Smoothing:        0.25,
		ShortWindowAlpha: 0.5,
		LongWindowSize:   80,
		Tolerance:        1.05,
	})

	// First shrink via drops/overload.
	for range 10 {
		l, ok := g.TryAcquire()
		if !ok {
			t.Fatal("acquire failed")
		}
		l.OnDrop(100 * time.Millisecond)
	}
	shrunk := g.Limit()
	if shrunk >= 10 {
		t.Fatalf("expected limit to shrink below 10 after drops, got %d", shrunk)
	}

	// Now drive busy clean traffic (~4ms RTT) and verify smooth ramp up.
	for range 50 {
		cur := g.Limit()
		leases := make([]*Lease, 0, cur)
		for range cur {
			if l, ok := g.TryAcquire(); ok {
				leases = append(leases, l)
			}
		}
		for _, l := range leases {
			l.OnSuccess(4 * time.Millisecond)
		}
	}

	recovered := g.Limit()
	if recovered <= shrunk+5 {
		t.Fatalf("expected limit to grow cleanly under low RTT: shrunk=%d, recovered=%d", shrunk, recovered)
	}
	if recovered > 40 {
		t.Fatalf("limit exceeded MaxLimit(40): got %d", recovered)
	}
}

func TestGradient2ConcurrencyBoundAndIdempotentLease(t *testing.T) {
	g := NewGradient2(Gradient2Config{
		InitialLimit: 6,
		MinLimit:     4,
		MaxLimit:     20,
	})

	var wg sync.WaitGroup
	var maxObserved int
	var mu sync.Mutex

	for range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				l, ok := g.TryAcquire()
				if !ok {
					time.Sleep(time.Millisecond)
					continue
				}
				inf := g.InFlight()
				lim := g.Limit()
				mu.Lock()
				if inf > maxObserved {
					maxObserved = inf
				}
				mu.Unlock()
				if inf > lim+1 {
					t.Errorf("inFlight %d exceeded limit %d", inf, lim)
				}
				time.Sleep(500 * time.Microsecond)
				// Double-calling must be idempotent and never corrupt InFlight.
				l.OnSuccess(2 * time.Millisecond)
				l.OnSuccess(2 * time.Millisecond)
				l.OnIgnore()
			}
		}()
	}
	wg.Wait()

	if g.InFlight() != 0 {
		t.Fatalf("expected 0 in-flight after all leases released, got %d", g.InFlight())
	}
	if maxObserved == 0 {
		t.Fatal("expected at least one concurrent acquisition")
	}
}

func BenchmarkGradient2AcquireRelease(b *testing.B) {
	g := NewGradient2(Gradient2Config{
		InitialLimit: 64,
		MinLimit:     4,
		MaxLimit:     256,
	})
	b.ResetTimer()
	for b.Loop() {
		l, ok := g.TryAcquire()
		if ok {
			l.OnSuccess(3 * time.Millisecond)
		}
	}
}
