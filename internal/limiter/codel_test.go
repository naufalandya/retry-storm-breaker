package limiter

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCoDelPrioritySheddingPreservesCriticalTraffic(t *testing.T) {
	g := NewGradient2(Gradient2Config{
		InitialLimit: 4,
		MinLimit:     4,
		MaxLimit:     4,
	})
	codel := NewCoDelShedder(g, CoDelConfig{
		TargetDelay:      10 * time.Millisecond,
		Interval:         40 * time.Millisecond,
		CriticalMaxDelay: 250 * time.Millisecond,
		MaxQueueSize:     32,
	})

	// Flood with slow BEST_EFFORT and CRITICAL requests simultaneously against a 4-slot bottleneck.
	var (
		critTotal   atomic.Int64
		critSuccess atomic.Int64
		beTotal     atomic.Int64
		beShed      atomic.Int64
		wg          sync.WaitGroup
	)

	for i := range 90 {
		prio := PriorityBestEffort
		if i%3 == 0 {
			prio = PriorityCritical
			critTotal.Add(1)
		} else {
			beTotal.Add(1)
		}

		wg.Add(1)
		go func(p Priority) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
			defer cancel()

			permit, err := codel.Admit(ctx, p)
			if err != nil {
				if p == PriorityBestEffort && errors.Is(err, ErrLoadShed) {
					beShed.Add(1)
				}
				return
			}
			// Simulate downstream processing under congestion (~18ms).
			time.Sleep(18 * time.Millisecond)
			permit.OnSuccess(18 * time.Millisecond)
			if p == PriorityCritical {
				critSuccess.Add(1)
			}
		}(prio)

		time.Sleep(2 * time.Millisecond)
	}
	wg.Wait()

	critRate := 100.0 * float64(critSuccess.Load()) / float64(critTotal.Load())
	if critRate < 90.0 {
		t.Fatalf("expected CRITICAL success rate >= 90%% under overload, got %.1f%% (%d/%d)",
			critRate, critSuccess.Load(), critTotal.Load())
	}
	if beShed.Load() == 0 {
		t.Fatalf("expected CoDel to shed BEST_EFFORT requests under sustained overload, got 0 shed out of %d", beTotal.Load())
	}

	snap := codel.Snapshot()
	if snap.QueueDepth != 0 {
		t.Fatalf("expected queue depth 0 after drain, got %d", snap.QueueDepth)
	}
}

func TestCoDelCriticalPreemptsBestEffortWhenQueueFull(t *testing.T) {
	g := NewGradient2(Gradient2Config{
		InitialLimit: 1,
		MinLimit:     1,
		MaxLimit:     1,
	})
	codel := NewCoDelShedder(g, CoDelConfig{
		TargetDelay:      50 * time.Millisecond,
		Interval:         200 * time.Millisecond,
		CriticalMaxDelay: 500 * time.Millisecond,
		MaxQueueSize:     2,
	})

	// Hold the single concurrency slot.
	holder, err := codel.Admit(context.Background(), PriorityCritical)
	if err != nil {
		t.Fatalf("unexpected error acquiring slot: %v", err)
	}

	// Fill the 2-slot queue with BEST_EFFORT waiters.
	beErrs := make(chan error, 2)
	for range 2 {
		go func() {
			p, err := codel.Admit(context.Background(), PriorityBestEffort)
			if err == nil {
				p.OnSuccess(2 * time.Millisecond)
			}
			beErrs <- err
		}()
	}

	// Wait until queue depth reaches 2.
	deadline := time.Now().Add(200 * time.Millisecond)
	for codel.Snapshot().QueueDepth < 2 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}

	// Now enqueue a CRITICAL request — it should preempt one BEST_EFFORT waiter!
	critDone := make(chan error, 1)
	go func() {
		p, err := codel.Admit(context.Background(), PriorityCritical)
		if err == nil {
			p.OnSuccess(2 * time.Millisecond)
		}
		critDone <- err
	}()

	// Expect one BEST_EFFORT waiter to be evicted with ErrLoadShed immediately.
	select {
	case err := <-beErrs:
		if !errors.Is(err, ErrLoadShed) {
			t.Fatalf("expected evicted BEST_EFFORT to receive ErrLoadShed, got %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("timed out waiting for BEST_EFFORT preemption")
	}

	// Release holder so CRITICAL completes cleanly.
	holder.OnSuccess(5 * time.Millisecond)
	if err := <-critDone; err != nil {
		t.Fatalf("expected CRITICAL request to succeed after preemption, got %v", err)
	}
	<-beErrs

	if codel.Snapshot().PreemptedCount == 0 {
		t.Fatal("expected PreemptedCount > 0")
	}
}

func TestCoDelContextCancellationDoesNotLeakSlot(t *testing.T) {
	g := NewGradient2(Gradient2Config{InitialLimit: 1, MinLimit: 1, MaxLimit: 1})
	codel := NewCoDelShedder(g, CoDelConfig{MaxQueueSize: 8})

	holder, err := codel.Admit(context.Background(), PriorityNormal)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err = codel.Admit(ctx, PriorityNormal)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}

	holder.OnSuccess(5 * time.Millisecond)
	if g.InFlight() != 0 {
		t.Fatalf("expected 0 in-flight, got %d", g.InFlight())
	}
	if codel.Snapshot().QueueDepth != 0 {
		t.Fatalf("expected empty queue, got %d", codel.Snapshot().QueueDepth)
	}
}

func BenchmarkCoDelAdmitFastPath(b *testing.B) {
	g := NewGradient2(Gradient2Config{InitialLimit: 64, MinLimit: 4, MaxLimit: 256})
	codel := NewCoDelShedder(g, CoDelConfig{})
	ctx := context.Background()

	b.ResetTimer()
	for b.Loop() {
		p, err := codel.Admit(ctx, PriorityCritical)
		if err == nil {
			p.OnSuccess(2 * time.Millisecond)
		}
	}
}
