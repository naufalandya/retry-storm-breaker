package limiter

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// Gradient2Config configures the Netflix Gradient2 adaptive concurrency limiter.
type Gradient2Config struct {
	// InitialLimit is the starting concurrency limit. Defaults to 20.
	InitialLimit int
	// MinLimit is the floor concurrency limit under severe overload. Defaults to 4.
	MinLimit int
	// MaxLimit is the ceiling concurrency limit under healthy load. Defaults to 200.
	MaxLimit int
	// Smoothing controls how quickly the concurrency limit adapts to new estimates (0 < Smoothing <= 1).
	// Defaults to 0.2.
	Smoothing float64
	// ShortWindowAlpha is the EWMA alpha for the short-window RTT tracker. Defaults to 0.4.
	ShortWindowAlpha float64
	// LongWindowSize is the effective sample count for the slow-moving baseline RTT EWMA.
	// Defaults to 100.
	LongWindowSize int
	// Tolerance allows slight RTT variance before shrinking (gradient = tolerance * longRTT / shortRTT).
	// Defaults to 1.05.
	Tolerance float64
	// MinGradient is the lower clamp for the gradient multiplier. Defaults to 0.5.
	MinGradient float64
	// MaxGradient is the upper clamp for the gradient multiplier. Defaults to 1.0.
	MaxGradient float64
	// QueueAllowanceFunc computes the Little's Law queue headroom added to the limit.
	// Defaults to sqrt(limit).
	QueueAllowanceFunc func(limit float64) float64
}

func (c *Gradient2Config) applyDefaults() {
	if c.MinLimit <= 0 {
		c.MinLimit = 4
	}
	if c.MaxLimit <= 0 {
		c.MaxLimit = 200
	}
	if c.MaxLimit < c.MinLimit {
		c.MaxLimit = c.MinLimit
	}
	if c.InitialLimit <= 0 {
		c.InitialLimit = 20
	}
	if c.InitialLimit < c.MinLimit {
		c.InitialLimit = c.MinLimit
	}
	if c.InitialLimit > c.MaxLimit {
		c.InitialLimit = c.MaxLimit
	}
	if c.Smoothing <= 0 || c.Smoothing > 1 {
		c.Smoothing = 0.2
	}
	if c.ShortWindowAlpha <= 0 || c.ShortWindowAlpha > 1 {
		c.ShortWindowAlpha = 0.4
	}
	if c.LongWindowSize <= 0 {
		c.LongWindowSize = 100
	}
	if c.Tolerance <= 0 {
		c.Tolerance = 1.05
	}
	if c.MinGradient <= 0 || c.MinGradient > 1 {
		c.MinGradient = 0.5
	}
	if c.MaxGradient <= 0 || c.MaxGradient < c.MinGradient {
		c.MaxGradient = 1.0
	}
	if c.QueueAllowanceFunc == nil {
		c.QueueAllowanceFunc = func(limit float64) float64 {
			if limit <= 1 {
				return 1
			}
			return math.Sqrt(limit)
		}
	}
}

// Gradient2Snapshot captures a point-in-time view of the limiter's control state.
type Gradient2Snapshot struct {
	Limit          int     `json:"limit"`
	EstimatedLimit float64 `json:"estimated_limit"`
	InFlight       int     `json:"in_flight"`
	ShortRTTMs     float64 `json:"short_rtt_ms"`
	LongRTTMs      float64 `json:"long_rtt_ms"`
	Gradient       float64 `json:"gradient"`
	Samples        uint64  `json:"samples"`
	Accepted       uint64  `json:"accepted"`
	Rejected       uint64  `json:"rejected"`
	Dropped        uint64  `json:"dropped"`
}

// Gradient2 implements the Netflix Gradient2 adaptive concurrency control algorithm.
//
// It continuously compares a short-window RTT EWMA against a slow-moving baseline RTT EWMA:
//
//	gradient = clamp(tolerance * longRTT / shortRTT, minGradient, maxGradient)
//	newLimit = limit * gradient + queueAllowance(limit)
//
// When downstream queues build up, shortRTT rises sharply above longRTT, driving gradient
// toward 0.5 and shedding concurrency before queueing delay triggers retry storms.
// When downstream recovers, shortRTT returns to baseline and gradient returns to 1.0,
// smoothly ramping concurrency back up via Little's Law queue headroom.
type Gradient2 struct {
	cfg Gradient2Config

	mu             sync.Mutex
	limit          float64
	inFlight       int
	shortRTT       float64 // nanoseconds
	longRTT        float64 // nanoseconds
	lastGradient   float64
	samples        uint64
	accepted       uint64
	rejected       uint64
	dropped        uint64
	maxInFlightWin int
}

// NewGradient2 constructs a new Gradient2 adaptive concurrency limiter.
func NewGradient2(cfg Gradient2Config) *Gradient2 {
	cfg.applyDefaults()
	return &Gradient2{
		cfg:          cfg,
		limit:        float64(cfg.InitialLimit),
		lastGradient: 1.0,
	}
}

// Lease represents an acquired concurrency slot from Gradient2.
// Exactly one completion method (OnSuccess, OnDrop, or OnIgnore) must be invoked.
type Lease struct {
	limiter  *Gradient2
	inFlight int
	done     atomic.Bool
}

// OnSuccess records a completed request with its observed round-trip latency and releases the slot.
func (l *Lease) OnSuccess(rtt time.Duration) {
	if l == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	l.limiter.complete(rtt, l.inFlight, false, false)
}

// OnDrop records a failed/timed-out request signaling downstream saturation and releases the slot.
func (l *Lease) OnDrop(rtt time.Duration) {
	if l == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	l.limiter.complete(rtt, l.inFlight, true, false)
}

// OnIgnore releases the concurrency slot without updating RTT or limit estimates
// (appropriate for fast 4xx client validation errors).
func (l *Lease) OnIgnore() {
	if l == nil || !l.done.CompareAndSwap(false, true) {
		return
	}
	l.limiter.complete(0, l.inFlight, false, true)
}

// TryAcquire attempts to acquire an in-flight concurrency slot immediately.
// Returns (lease, true) if admitted, or (nil, false) if the current adaptive limit is reached.
func (g *Gradient2) TryAcquire() (*Lease, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	currentLimit := g.currentLimitLocked()
	if g.inFlight >= currentLimit {
		g.rejected++
		return nil, false
	}

	g.inFlight++
	if g.inFlight > g.maxInFlightWin {
		g.maxInFlightWin = g.inFlight
	}
	g.accepted++

	return &Lease{
		limiter:  g,
		inFlight: g.inFlight,
	}, true
}

// Limit returns the current integer concurrency limit.
func (g *Gradient2) Limit() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.currentLimitLocked()
}

// InFlight returns the number of currently executing requests.
func (g *Gradient2) InFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inFlight
}

// Snapshot returns a thread-safe copy of the limiter's metrics and internal control variables.
func (g *Gradient2) Snapshot() Gradient2Snapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	return Gradient2Snapshot{
		Limit:          g.currentLimitLocked(),
		EstimatedLimit: g.limit,
		InFlight:       g.inFlight,
		ShortRTTMs:     g.shortRTT / float64(time.Millisecond),
		LongRTTMs:      g.longRTT / float64(time.Millisecond),
		Gradient:       g.lastGradient,
		Samples:        g.samples,
		Accepted:       g.accepted,
		Rejected:       g.rejected,
		Dropped:        g.dropped,
	}
}

func (g *Gradient2) currentLimitLocked() int {
	n := int(math.Round(g.limit))
	if n < g.cfg.MinLimit {
		return g.cfg.MinLimit
	}
	if n > g.cfg.MaxLimit {
		return g.cfg.MaxLimit
	}
	return n
}

func (g *Gradient2) complete(rtt time.Duration, acquiredInFlight int, dropped bool, ignore bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.inFlight > 0 {
		g.inFlight--
	}
	if ignore {
		return
	}

	g.samples++
	sampleNs := float64(rtt.Nanoseconds())
	if sampleNs < 1 {
		sampleNs = 1
	}

	if dropped {
		g.dropped++
		// Feed elevated latency into shortRTT so subsequent completions also see congestion,
		// and apply an immediate multiplicative backoff on the limit.
		if g.shortRTT == 0 {
			g.shortRTT = sampleNs
			g.longRTT = sampleNs
		} else {
			g.shortRTT = g.shortRTT*(1-g.cfg.ShortWindowAlpha) + sampleNs*g.cfg.ShortWindowAlpha
		}
		g.lastGradient = g.cfg.MinGradient
		target := g.limit * g.cfg.MinGradient
		newLimit := g.limit*(1-g.cfg.Smoothing) + target*g.cfg.Smoothing
		g.limit = clampFloat(newLimit, float64(g.cfg.MinLimit), float64(g.cfg.MaxLimit))
		return
	}

	// Update short-window and long-window RTT trackers.
	if g.shortRTT == 0 || g.longRTT == 0 {
		g.shortRTT = sampleNs
		g.longRTT = sampleNs
	} else {
		g.shortRTT = g.shortRTT*(1-g.cfg.ShortWindowAlpha) + sampleNs*g.cfg.ShortWindowAlpha

		// Long-window EWMA adapts slowly upward (damped against brownout spikes so
		// sustained overload does not erase the baseline) and faster downward when
		// downstream latency genuinely improves.
		longAlpha := 1.0 / float64(g.cfg.LongWindowSize)
		if sampleNs < g.longRTT {
			// Faster downward adaptation when latency drops (e.g., after warmup or recovery).
			downAlpha := math.Min(0.15, longAlpha*4)
			g.longRTT = g.longRTT*(1-downAlpha) + sampleNs*downAlpha
		} else {
			// Cap upward sample influence at 2x current baseline to prevent brownout drift.
			capped := math.Min(sampleNs, g.longRTT*2.0)
			g.longRTT = g.longRTT*(1-longAlpha) + capped*longAlpha
		}
	}

	// Gradient2 core equation:
	//   gradient = clamp(tolerance * longRTT / shortRTT, minGradient, maxGradient)
	rawGradient := g.cfg.Tolerance * (g.longRTT / g.shortRTT)
	gradient := clampFloat(rawGradient, g.cfg.MinGradient, g.cfg.MaxGradient)
	g.lastGradient = gradient

	// Little's Law queue allowance: only allow upward growth if we are actually utilizing
	// at least half the current concurrency limit (app-limited guard prevents unbounded
	// limit inflation during idle periods).
	queueAllowance := 0.0
	observedConcurrency := math.Max(float64(acquiredInFlight), float64(g.inFlight+1))
	if gradient >= 0.95 && observedConcurrency >= g.limit*0.5 {
		queueAllowance = g.cfg.QueueAllowanceFunc(g.limit)
	} else if gradient < 0.95 {
		// Under congestion, scale queue allowance down with gradient so limits shrink briskly.
		queueAllowance = g.cfg.QueueAllowanceFunc(g.limit) * (gradient - g.cfg.MinGradient)
		if queueAllowance < 0 {
			queueAllowance = 0
		}
	}

	estimatedLimit := g.limit*gradient + queueAllowance
	// Prevent shrinking when app-limited and healthy, but always allow shrinking under congestion.
	if gradient >= 0.95 && estimatedLimit < g.limit {
		estimatedLimit = g.limit
	}

	newLimit := g.limit*(1-g.cfg.Smoothing) + estimatedLimit*g.cfg.Smoothing
	g.limit = clampFloat(newLimit, float64(g.cfg.MinLimit), float64(g.cfg.MaxLimit))
}

func clampFloat(v, minV, maxV float64) float64 {
	if v < minV {
		return minV
	}
	if v > maxV {
		return maxV
	}
	return v
}
