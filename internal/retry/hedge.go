package retry

import (
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// HedgeConfig configures the Tail-At-Scale hedged request controller.
type HedgeConfig struct {
	// Percentile sets the latency quantile threshold above which a secondary hedged
	// request is dispatched (e.g., 0.95 for p95). Defaults to 0.95.
	Percentile float64
	// SampleWindow is the number of recent request latencies retained to estimate Percentile.
	// Defaults to 256.
	SampleWindow int
	// MinSamples is the number of observations required before switching from InitialDelay
	// to the live empirical percentile threshold. Defaults to 20.
	MinSamples int
	// InitialDelay is the hedge trigger delay used during warmup before MinSamples are collected.
	// Defaults to 25ms.
	InitialDelay time.Duration
	// MinDelay floors the computed hedge trigger delay. Defaults to 2ms.
	MinDelay time.Duration
	// MaxDelay caps the computed hedge trigger delay. Defaults to 250ms.
	MaxDelay time.Duration
	// MaxHedgeRatio caps extra hedged requests as a fraction of normal volume (default 0.05 = 5%).
	MaxHedgeRatio float64
	// BudgetWindow is the sliding window for the hedge load budget. Defaults to 10s.
	BudgetWindow time.Duration
	// MinHedgesPerWindow allows small hedge bursts at very low volume (default 0 when DisableMinAllowance is true).
	MinHedgesPerWindow int
	// DisableMinAllowance strictly enforces <= MaxHedgeRatio with zero floor.
	DisableMinAllowance bool
}

func (c *HedgeConfig) applyDefaults() {
	if c.Percentile <= 0 || c.Percentile >= 1 {
		c.Percentile = 0.95
	}
	if c.SampleWindow <= 0 {
		c.SampleWindow = 256
	}
	if c.MinSamples <= 0 {
		c.MinSamples = 20
	}
	if c.InitialDelay <= 0 {
		c.InitialDelay = 25 * time.Millisecond
	}
	if c.MinDelay <= 0 {
		c.MinDelay = 2 * time.Millisecond
	}
	if c.MaxDelay <= 0 {
		c.MaxDelay = 250 * time.Millisecond
	}
	if c.MaxDelay < c.MinDelay {
		c.MaxDelay = c.MinDelay
	}
	if c.MaxHedgeRatio <= 0 || c.MaxHedgeRatio > 1 {
		c.MaxHedgeRatio = 0.05
	}
	if c.BudgetWindow <= 0 {
		c.BudgetWindow = 10 * time.Second
	}
}

// HedgeOutcome describes how an individual hedged execution resolved.
type HedgeOutcome struct {
	Hedged         bool
	BudgetDenied   bool
	Winner         string // "primary", "hedge", or "none"
	HedgeDelay     time.Duration
	Elapsed        time.Duration
	LoserCancelled bool
}

// HedgeSnapshot captures aggregate hedged request telemetry.
type HedgeSnapshot struct {
	TotalRequests      uint64         `json:"total_requests"`
	HedgesFired        uint64         `json:"hedges_fired"`
	HedgesDenied       uint64         `json:"hedges_denied"`
	PrimaryWins        uint64         `json:"primary_wins"`
	HedgeWins          uint64         `json:"hedge_wins"`
	LosersCancelled    uint64         `json:"losers_cancelled"`
	CurrentThresholdMs float64        `json:"current_threshold_ms"`
	ExtraLoadRatio     float64        `json:"extra_load_ratio"`
	Budget             BudgetSnapshot `json:"budget"`
}

// HedgeController implements Dean & Barroso's "Tail at Scale" hedged requests.
//
// It tracks the live empirical latency distribution (default p95) and fires a secondary
// request ONLY when the primary exceeds that threshold AND the strict hedging budget
// (default <= 5% extra load) permits it. As soon as either attempt succeeds, the slower
// in-flight attempt's context is cancelled immediately.
type HedgeController struct {
	cfg    HedgeConfig
	budget *Budget

	mu       sync.Mutex
	samples  []time.Duration
	writeIdx int
	filled   bool

	totalRequests   atomic.Uint64
	hedgesFired     atomic.Uint64
	hedgesDenied    atomic.Uint64
	primaryWins     atomic.Uint64
	hedgeWins       atomic.Uint64
	losersCancelled atomic.Uint64
}

// NewHedgeController constructs a bounded Tail-At-Scale hedged request controller.
func NewHedgeController(cfg HedgeConfig) *HedgeController {
	cfg.applyDefaults()
	budget := NewBudget(BudgetConfig{
		Window:              cfg.BudgetWindow,
		Buckets:             20,
		MaxRetryRatio:       cfg.MaxHedgeRatio,
		MinRetriesPerWindow: cfg.MinHedgesPerWindow,
		DisableMinAllowance: cfg.DisableMinAllowance,
	})
	return &HedgeController{
		cfg:     cfg,
		budget:  budget,
		samples: make([]time.Duration, cfg.SampleWindow),
	}
}

// Threshold returns the current latency threshold before dispatching a hedged request.
func (h *HedgeController) Threshold() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()

	count := h.writeIdx
	if h.filled {
		count = len(h.samples)
	}
	if count < h.cfg.MinSamples {
		return clampDuration(h.cfg.InitialDelay, h.cfg.MinDelay, h.cfg.MaxDelay)
	}

	buf := make([]time.Duration, count)
	copy(buf, h.samples[:count])
	slices.Sort(buf)

	idx := int(math.Ceil(h.cfg.Percentile*float64(count))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= count {
		idx = count - 1
	}
	return clampDuration(buf[idx], h.cfg.MinDelay, h.cfg.MaxDelay)
}

// RecordLatency adds a latency observation to the sliding percentile window.
func (h *HedgeController) RecordLatency(d time.Duration) {
	if d <= 0 {
		d = time.Microsecond
	}
	h.mu.Lock()
	h.samples[h.writeIdx] = d
	h.writeIdx++
	if h.writeIdx >= len(h.samples) {
		h.writeIdx = 0
		h.filled = true
	}
	h.mu.Unlock()
}

// Snapshot returns a thread-safe snapshot of hedging performance and budget state.
func (h *HedgeController) Snapshot() HedgeSnapshot {
	total := h.totalRequests.Load()
	fired := h.hedgesFired.Load()
	var extraRatio float64
	if total > 0 {
		extraRatio = float64(fired) / float64(total)
	}
	return HedgeSnapshot{
		TotalRequests:      total,
		HedgesFired:        fired,
		HedgesDenied:       h.hedgesDenied.Load(),
		PrimaryWins:        h.primaryWins.Load(),
		HedgeWins:          h.hedgeWins.Load(),
		LosersCancelled:    h.losersCancelled.Load(),
		CurrentThresholdMs: float64(h.Threshold()) / float64(time.Millisecond),
		ExtraLoadRatio:     extraRatio,
		Budget:             h.budget.Snapshot(),
	}
}

// Do executes a side-effect-only idempotent operation with bounded tail hedging.
func (h *HedgeController) Do(ctx context.Context, fn func(context.Context) error) (HedgeOutcome, error) {
	_, outcome, err := DoHedged(ctx, h, func(callCtx context.Context) (struct{}, error) {
		return struct{}{}, fn(callCtx)
	})
	return outcome, err
}

type hedgeResult[T any] struct {
	val     T
	err     error
	elapsed time.Duration
}

// DoHedged executes an idempotent operation fn with bounded p95 tail-latency hedging.
// Only safe for idempotent reads/operations. When a hedged secondary call is launched,
// whichever attempt succeeds first immediately cancels the slower attempt's context.
func DoHedged[T any](
	ctx context.Context,
	h *HedgeController,
	fn func(context.Context) (T, error),
) (T, HedgeOutcome, error) {
	var zero T
	start := time.Now()
	h.totalRequests.Add(1)
	h.budget.RecordRequest()

	threshold := h.Threshold()
	outcome := HedgeOutcome{
		HedgeDelay: threshold,
		Winner:     "none",
	}

	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()

	primaryCh := make(chan hedgeResult[T], 1)
	go func() {
		callStart := time.Now()
		val, err := fn(primaryCtx)
		primaryCh <- hedgeResult[T]{val: val, err: err, elapsed: time.Since(callStart)}
	}()

	timer := time.NewTimer(threshold)
	defer timer.Stop()

	// Phase 1: Wait for primary to finish before threshold, or trigger hedge timer.
	select {
	case res := <-primaryCh:
		outcome.Elapsed = time.Since(start)
		h.RecordLatency(res.elapsed)
		if res.err == nil {
			outcome.Winner = "primary"
			h.primaryWins.Add(1)
		}
		return res.val, outcome, res.err

	case <-ctx.Done():
		cancelPrimary()
		outcome.Elapsed = time.Since(start)
		return zero, outcome, ctx.Err()

	case <-timer.C:
		// Primary exceeded observed p95 threshold; consult hedge budget.
		if !h.budget.AllowRetry() {
			outcome.BudgetDenied = true
			h.hedgesDenied.Add(1)
			select {
			case res := <-primaryCh:
				outcome.Elapsed = time.Since(start)
				h.RecordLatency(res.elapsed)
				if res.err == nil {
					outcome.Winner = "primary"
					h.primaryWins.Add(1)
				}
				return res.val, outcome, res.err
			case <-ctx.Done():
				cancelPrimary()
				outcome.Elapsed = time.Since(start)
				return zero, outcome, ctx.Err()
			}
		}
	}

	// Phase 2: Fire secondary hedged request and race against primary.
	outcome.Hedged = true
	h.hedgesFired.Add(1)

	hedgeCtx, cancelHedge := context.WithCancel(ctx)
	defer cancelHedge()

	hedgeCh := make(chan hedgeResult[T], 1)
	go func() {
		callStart := time.Now()
		val, err := fn(hedgeCtx)
		hedgeCh <- hedgeResult[T]{val: val, err: err, elapsed: time.Since(callStart)}
	}()

	var primaryDone, hedgeDone bool
	var lastErr error

	for !primaryDone || !hedgeDone {
		select {
		case res := <-primaryCh:
			primaryDone = true
			primaryCh = nil
			h.RecordLatency(res.elapsed)
			if res.err == nil {
				if !hedgeDone {
					cancelHedge()
					outcome.LoserCancelled = true
					h.losersCancelled.Add(1)
				}
				outcome.Winner = "primary"
				outcome.Elapsed = time.Since(start)
				h.primaryWins.Add(1)
				return res.val, outcome, nil
			}
			lastErr = res.err

		case res := <-hedgeCh:
			hedgeDone = true
			hedgeCh = nil
			if res.err == nil {
				if !primaryDone {
					cancelPrimary()
					outcome.LoserCancelled = true
					h.losersCancelled.Add(1)
					// Record the straggler's elapsed duration so the empirical tail threshold
					// continues to accurately reflect upstream p95 behavior.
					h.RecordLatency(time.Since(start))
				}
				outcome.Winner = "hedge"
				outcome.Elapsed = time.Since(start)
				h.hedgeWins.Add(1)
				return res.val, outcome, nil
			}
			lastErr = res.err

		case <-ctx.Done():
			cancelPrimary()
			cancelHedge()
			outcome.Elapsed = time.Since(start)
			return zero, outcome, ctx.Err()
		}
	}

	outcome.Elapsed = time.Since(start)
	return zero, outcome, lastErr
}

func clampDuration(v, minV, maxV time.Duration) time.Duration {
	if v < minV {
		return minV
	}
	if v > maxV {
		return maxV
	}
	return v
}
