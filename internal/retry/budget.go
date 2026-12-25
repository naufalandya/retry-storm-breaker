package retry

import (
	"math"
	"math/rand/v2"
	"sync"
	"time"
)

// BudgetConfig configures the Google SRE sliding-window adaptive retry budget.
type BudgetConfig struct {
	// Window is the total sliding time window over which request/retry ratios are tracked.
	// Defaults to 10s.
	Window time.Duration
	// Buckets is the number of ring-buffer slices subdividing Window. Defaults to 20.
	Buckets int
	// MaxRetryRatio caps retries as a fraction of normal request volume (e.g., 0.10 = 10%).
	// Defaults to 0.10.
	MaxRetryRatio float64
	// MinRetriesPerWindow guarantees a minimum retry allowance during very low-QPS periods.
	// Once windowRequests * MaxRetryRatio exceeds MinRetriesPerWindow, the hard ratio cap governs.
	// Defaults to 1. Set DisableMinAllowance to true to enforce a strict 0 floor.
	MinRetriesPerWindow int
	// DisableMinAllowance enforces a strict floor of 0 retries regardless of low volume.
	DisableMinAllowance bool
	// Clock allows deterministic time injection in unit tests. Defaults to time.Now.
	Clock func() time.Time
}

func (c *BudgetConfig) applyDefaults() {
	if c.Window <= 0 {
		c.Window = 10 * time.Second
	}
	if c.Buckets <= 0 {
		c.Buckets = 20
	}
	if c.MaxRetryRatio <= 0 {
		c.MaxRetryRatio = 0.10
	}
	if c.MaxRetryRatio > 1.0 {
		c.MaxRetryRatio = 1.0
	}
	if !c.DisableMinAllowance && c.MinRetriesPerWindow <= 0 {
		c.MinRetriesPerWindow = 1
	}
	if c.DisableMinAllowance {
		c.MinRetriesPerWindow = 0
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
}

// BudgetSnapshot captures point-in-time retry budget metrics.
type BudgetSnapshot struct {
	WindowRequests      uint64  `json:"window_requests"`
	WindowRetries       uint64  `json:"window_retries"`
	WindowRetryRatio    float64 `json:"window_retry_ratio"`
	MaxRetryRatio       float64 `json:"max_retry_ratio"`
	TotalRequests       uint64  `json:"total_requests"`
	TotalRetriesAllowed uint64  `json:"total_retries_allowed"`
	TotalRetriesDenied  uint64  `json:"total_retries_denied"`
	OverallRetryRatio   float64 `json:"overall_retry_ratio"`
}

type bucket struct {
	requests uint64
	retries  uint64
}

// Budget implements a Google SRE sliding-window retry budget.
//
// By bounding retries to a fixed percentage (default <= 10%) of normal request volume
// across a rolling window, retry amplification cannot compound into a metastable storm
// during downstream brownouts.
type Budget struct {
	cfg            BudgetConfig
	bucketDuration time.Duration

	mu                  sync.Mutex
	buckets             []bucket
	activeIndex         int
	lastBucketTime      time.Time
	totalRequests       uint64
	totalRetriesAllowed uint64
	totalRetriesDenied  uint64
}

// NewBudget creates a sliding-window adaptive retry budget.
func NewBudget(cfg BudgetConfig) *Budget {
	cfg.applyDefaults()
	bd := cfg.Window / time.Duration(cfg.Buckets)
	if bd <= 0 {
		bd = time.Millisecond
	}
	return &Budget{
		cfg:            cfg,
		bucketDuration: bd,
		buckets:        make([]bucket, cfg.Buckets),
		lastBucketTime: cfg.Clock(),
	}
}

// RecordRequest records an initial (non-retry) request attempt into the sliding window.
func (b *Budget) RecordRequest() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.advanceLocked(b.cfg.Clock())
	b.buckets[b.activeIndex].requests++
	b.totalRequests++
}

// AllowRetry attempts to consume one retry token from the sliding-window budget.
// Returns true if granting this retry keeps retries within the configured ratio cap.
func (b *Budget) AllowRetry() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.advanceLocked(b.cfg.Clock())

	var winReq, winRet uint64
	for i := range b.buckets {
		winReq += b.buckets[i].requests
		winRet += b.buckets[i].retries
	}

	ratioAllowance := uint64(math.Floor(float64(winReq) * b.cfg.MaxRetryRatio))
	allowance := ratioAllowance
	if uint64(b.cfg.MinRetriesPerWindow) > allowance {
		allowance = uint64(b.cfg.MinRetriesPerWindow)
	}

	if winRet+1 <= allowance {
		b.buckets[b.activeIndex].retries++
		b.totalRetriesAllowed++
		return true
	}

	b.totalRetriesDenied++
	return false
}

// Snapshot returns a thread-safe copy of the retry budget counters and ratios.
func (b *Budget) Snapshot() BudgetSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.advanceLocked(b.cfg.Clock())

	var winReq, winRet uint64
	for i := range b.buckets {
		winReq += b.buckets[i].requests
		winRet += b.buckets[i].retries
	}

	var winRatio, overallRatio float64
	if winReq > 0 {
		winRatio = float64(winRet) / float64(winReq)
	}
	if b.totalRequests > 0 {
		overallRatio = float64(b.totalRetriesAllowed) / float64(b.totalRequests)
	}

	return BudgetSnapshot{
		WindowRequests:      winReq,
		WindowRetries:       winRet,
		WindowRetryRatio:    winRatio,
		MaxRetryRatio:       b.cfg.MaxRetryRatio,
		TotalRequests:       b.totalRequests,
		TotalRetriesAllowed: b.totalRetriesAllowed,
		TotalRetriesDenied:  b.totalRetriesDenied,
		OverallRetryRatio:   overallRatio,
	}
}

func (b *Budget) advanceLocked(now time.Time) {
	elapsed := now.Sub(b.lastBucketTime)
	if elapsed < b.bucketDuration {
		return
	}

	steps := int(elapsed / b.bucketDuration)
	if steps >= len(b.buckets) {
		for i := range b.buckets {
			b.buckets[i] = bucket{}
		}
		b.activeIndex = 0
		b.lastBucketTime = now
		return
	}

	for range steps {
		b.activeIndex = (b.activeIndex + 1) % len(b.buckets)
		b.buckets[b.activeIndex] = bucket{}
	}
	b.lastBucketTime = b.lastBucketTime.Add(time.Duration(steps) * b.bucketDuration)
}

// FullJitterBackoff computes AWS-style Full Jitter Exponential Backoff:
//
//	sleep = rand(0, min(maxDelay, base * 2^attempt))
//
// Attempt is 0-indexed (attempt 0 uses [0, base], attempt 1 uses [0, 2*base], etc.).
func FullJitterBackoff(attempt int, base, maxDelay time.Duration) time.Duration {
	ceiling := exponentialCeiling(attempt, base, maxDelay)
	if ceiling <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(ceiling) + 1))
}

// FullJitterBackoffWithRand computes Full Jitter Exponential Backoff using a caller-provided RNG
// for deterministic testing and reproducible simulations.
func FullJitterBackoffWithRand(attempt int, base, maxDelay time.Duration, rng *rand.Rand) time.Duration {
	ceiling := exponentialCeiling(attempt, base, maxDelay)
	if ceiling <= 0 {
		return 0
	}
	if rng == nil {
		return time.Duration(rand.Int64N(int64(ceiling) + 1))
	}
	return time.Duration(rng.Int64N(int64(ceiling) + 1))
}

func exponentialCeiling(attempt int, base, maxDelay time.Duration) time.Duration {
	if base <= 0 || maxDelay <= 0 {
		return 0
	}
	if attempt <= 0 {
		if base > maxDelay {
			return maxDelay
		}
		return base
	}
	// Guard against int64 overflow when shifting.
	ceiling := base
	for range attempt {
		if ceiling >= maxDelay || ceiling > math.MaxInt64/2 {
			return maxDelay
		}
		ceiling *= 2
	}
	if ceiling > maxDelay {
		return maxDelay
	}
	return ceiling
}
