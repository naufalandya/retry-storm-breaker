package limiter

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"
)

// ErrLoadShed indicates a request was proactively shed by CoDel or queue capacity protection.
var ErrLoadShed = errors.New("request shed by CoDel priority load shedder")

// CoDelConfig configures the CoDel (Controlled Delay) priority-aware load shedder.
type CoDelConfig struct {
	// TargetDelay is the acceptable standing queue delay before CoDel signals congestion.
	// Defaults to 15ms.
	TargetDelay time.Duration
	// Interval is the sliding observation window for sustained sojourn violations.
	// Defaults to 100ms.
	Interval time.Duration
	// CriticalMaxDelay is the hard upper bound on queue delay for CRITICAL requests.
	// Defaults to 8 * TargetDelay.
	CriticalMaxDelay time.Duration
	// MaxQueueSize bounds total waiting requests across all priority classes.
	// Defaults to 128.
	MaxQueueSize int
	// Clock allows deterministic time injection in unit tests. Defaults to time.Now.
	Clock func() time.Time
}

func (c *CoDelConfig) applyDefaults() {
	if c.TargetDelay <= 0 {
		c.TargetDelay = 15 * time.Millisecond
	}
	if c.Interval <= 0 {
		c.Interval = 100 * time.Millisecond
	}
	if c.CriticalMaxDelay <= 0 {
		c.CriticalMaxDelay = 8 * c.TargetDelay
	}
	if c.MaxQueueSize <= 0 {
		c.MaxQueueSize = 128
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
}

// CoDelSnapshot captures point-in-time CoDel queue and shedding telemetry.
type CoDelSnapshot struct {
	QueueDepth         int               `json:"queue_depth"`
	Dropping           bool              `json:"dropping"`
	DropCount          uint64            `json:"drop_count"`
	LastSojournMs      float64           `json:"last_sojourn_ms"`
	AdmittedByPriority map[string]uint64 `json:"admitted_by_priority"`
	ShedByPriority     map[string]uint64 `json:"shed_by_priority"`
	PreemptedCount     uint64            `json:"preempted_count"`
}

type waiter struct {
	priority   Priority
	enqueuedAt time.Time
	ch         chan waiterResult
	removed    bool
}

type waiterResult struct {
	lease *Lease
	err   error
}

// CoDelShedder pairs a priority queue and Jacobson/Nichols Controlled Delay (CoDel)
// congestion controller with a Gradient2 adaptive concurrency limiter.
//
// Under healthy load, requests acquire Gradient2 slots immediately with zero queueing.
// Under overload, requests enter priority-stratified queues (CRITICAL > NORMAL > BEST_EFFORT).
// Once queue sojourn exceeds TargetDelay for Interval, CoDel enters dropping mode and
// sheds BEST_EFFORT (and throttled NORMAL) requests before they waste downstream CPU,
// preserving capacity for CRITICAL requests.
type CoDelShedder struct {
	cfg     CoDelConfig
	limiter *Gradient2

	mu sync.Mutex
	// Priority buckets indexed by Priority (0=Critical, 1=Normal, 2=BestEffort).
	queues [3][]*waiter

	// CoDel state machine variables.
	firstAboveTime time.Time
	dropping       bool
	dropNext       time.Time
	dropCount      uint64
	lastSojourn    time.Duration

	// Telemetry counters.
	admitted  [3]uint64
	shed      [3]uint64
	preempted uint64
}

// NewCoDelShedder creates a priority-aware CoDel load shedder backed by a Gradient2 limiter.
func NewCoDelShedder(limiter *Gradient2, cfg CoDelConfig) *CoDelShedder {
	cfg.applyDefaults()
	return &CoDelShedder{
		cfg:     cfg,
		limiter: limiter,
	}
}

// Permit represents an admitted request holding a Gradient2 concurrency lease.
type Permit struct {
	shedder *CoDelShedder
	lease   *Lease
	sojourn time.Duration
	done    bool
	mu      sync.Mutex
}

// Sojourn returns the time this request waited in the priority queue before admission.
func (p *Permit) Sojourn() time.Duration {
	if p == nil {
		return 0
	}
	return p.sojourn
}

// OnSuccess completes the permit with a healthy RTT and wakes the highest-priority waiter.
func (p *Permit) OnSuccess(rtt time.Duration) {
	p.finish(func(l *Lease) { l.OnSuccess(rtt) })
}

// OnDrop completes the permit with a failure/timeout signal and wakes the highest-priority waiter.
func (p *Permit) OnDrop(rtt time.Duration) {
	p.finish(func(l *Lease) { l.OnDrop(rtt) })
}

// OnIgnore releases the permit without modifying RTT estimates and wakes the highest-priority waiter.
func (p *Permit) OnIgnore() {
	p.finish(func(l *Lease) { l.OnIgnore() })
}

func (p *Permit) finish(fn func(*Lease)) {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return
	}
	p.done = true
	lease := p.lease
	shedder := p.shedder
	p.mu.Unlock()

	if lease != nil {
		fn(lease)
	}
	if shedder != nil {
		shedder.dispatchWaiters()
	}
}

// Admit attempts to admit a request of the given priority.
// If a concurrency slot is immediately available and no higher-priority work is waiting,
// it succeeds with zero wait. Otherwise it queues by priority and applies CoDel shedding.
func (c *CoDelShedder) Admit(ctx context.Context, priority Priority) (*Permit, error) {
	pIdx := clampPriority(priority)

	// Fast path: check if we can acquire immediately without bypassing queued higher-priority work.
	c.mu.Lock()
	now := c.cfg.Clock()

	// Fast admission check if no higher-priority waiters are queued.
	if !c.hasHigherPriorityWaitersLocked(pIdx) {
		if lease, ok := c.limiter.TryAcquire(); ok {
			c.recordSojournLocked(now, 0)
			c.admitted[pIdx]++
			c.mu.Unlock()
			return &Permit{shedder: c, lease: lease, sojourn: 0}, nil
		}
	}

	// Fast proactive shed for BEST_EFFORT when CoDel is actively dropping.
	if pIdx == PriorityBestEffort && c.dropping {
		c.shed[pIdx]++
		c.mu.Unlock()
		return nil, ErrLoadShed
	}

	// Enforce bounded queue capacity with priority preemption:
	// a higher-priority request may evict a queued lower-priority request.
	if c.queueDepthLocked() >= c.cfg.MaxQueueSize {
		if !c.evictLowerPriorityLocked(pIdx) {
			c.shed[pIdx]++
			c.mu.Unlock()
			return nil, ErrLoadShed
		}
	}

	w := &waiter{
		priority:   pIdx,
		enqueuedAt: now,
		ch:         make(chan waiterResult, 1),
	}
	c.queues[pIdx] = append(c.queues[pIdx], w)
	c.mu.Unlock()

	// Re-check dispatch in case a slot opened concurrently while enqueuing.
	c.dispatchWaiters()

	select {
	case res := <-w.ch:
		if res.err != nil {
			return nil, res.err
		}
		sojourn := c.cfg.Clock().Sub(w.enqueuedAt)
		if sojourn < 0 {
			sojourn = 0
		}
		return &Permit{shedder: c, lease: res.lease, sojourn: sojourn}, nil

	case <-ctx.Done():
		c.mu.Lock()
		if !w.removed {
			c.removeWaiterLocked(w)
			c.shed[pIdx]++
			c.mu.Unlock()
			return nil, ctx.Err()
		}
		c.mu.Unlock()

		// A dispatcher already popped w right as ctx expired; drain result and release lease if granted.
		res := <-w.ch
		if res.lease != nil {
			res.lease.OnIgnore()
			c.dispatchWaiters()
		}
		return nil, ctx.Err()
	}
}

// Snapshot returns a thread-safe snapshot of CoDel state and per-priority counters.
func (c *CoDelShedder) Snapshot() CoDelSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return CoDelSnapshot{
		QueueDepth:    c.queueDepthLocked(),
		Dropping:      c.dropping,
		DropCount:     c.dropCount,
		LastSojournMs: float64(c.lastSojourn) / float64(time.Millisecond),
		AdmittedByPriority: map[string]uint64{
			PriorityCritical.String():   c.admitted[PriorityCritical],
			PriorityNormal.String():     c.admitted[PriorityNormal],
			PriorityBestEffort.String(): c.admitted[PriorityBestEffort],
		},
		ShedByPriority: map[string]uint64{
			PriorityCritical.String():   c.shed[PriorityCritical],
			PriorityNormal.String():     c.shed[PriorityNormal],
			PriorityBestEffort.String(): c.shed[PriorityBestEffort],
		},
		PreemptedCount: c.preempted,
	}
}

// dispatchWaiters drains queued waiters in strict priority order while applying CoDel rules.
func (c *CoDelShedder) dispatchWaiters() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.cfg.Clock()

	// First sweep expired low-priority waiters if the queue is congested so they fail fast.
	c.sweepExpiredLocked(now)

	for {
		w := c.peekNextWaiterLocked()
		if w == nil {
			return
		}

		sojourn := now.Sub(w.enqueuedAt)
		if sojourn < 0 {
			sojourn = 0
		}

		// Evaluate CoDel shedding policy before consuming a concurrency slot.
		if c.shouldShedOnDequeueLocked(now, w.priority, sojourn) {
			c.popWaiterLocked(w.priority)
			c.shed[w.priority]++
			w.ch <- waiterResult{err: ErrLoadShed}
			continue
		}

		lease, ok := c.limiter.TryAcquire()
		if !ok {
			return
		}

		c.popWaiterLocked(w.priority)
		c.recordSojournLocked(now, sojourn)
		c.admitted[w.priority]++
		w.ch <- waiterResult{lease: lease}
	}
}

func (c *CoDelShedder) sweepExpiredLocked(now time.Time) {
	// Proactively shed BEST_EFFORT waiters that have already exceeded TargetDelay,
	// and NORMAL waiters exceeding 3x TargetDelay when CoDel is dropping.
	for _, p := range []Priority{PriorityBestEffort, PriorityNormal} {
		q := c.queues[p]
		if len(q) == 0 {
			continue
		}
		kept := q[:0]
		for _, w := range q {
			sojourn := now.Sub(w.enqueuedAt)
			if p == PriorityBestEffort && (c.dropping || sojourn > c.cfg.TargetDelay) {
				w.removed = true
				c.shed[p]++
				w.ch <- waiterResult{err: ErrLoadShed}
				continue
			}
			if p == PriorityNormal && c.dropping && sojourn > 3*c.cfg.TargetDelay {
				w.removed = true
				c.shed[p]++
				w.ch <- waiterResult{err: ErrLoadShed}
				continue
			}
			kept = append(kept, w)
		}
		c.queues[p] = kept
	}
}

func (c *CoDelShedder) shouldShedOnDequeueLocked(now time.Time, p Priority, sojourn time.Duration) bool {
	c.recordSojournLocked(now, sojourn)

	switch p {
	case PriorityBestEffort:
		// Shed BEST_EFFORT immediately when CoDel is dropping or sojourn exceeds target.
		return c.dropping || sojourn > c.cfg.TargetDelay

	case PriorityNormal:
		if !c.dropping {
			return false
		}
		// Classic CoDel interval-based drop schedule for NORMAL traffic.
		if !now.Before(c.dropNext) {
			c.dropCount++
			c.dropNext = c.nextDropTime(now, c.dropCount)
			return true
		}
		return sojourn > 3*c.cfg.TargetDelay

	case PriorityCritical:
		// Protect CRITICAL traffic unless sojourn exceeds the hard CriticalMaxDelay safety valve.
		return sojourn > c.cfg.CriticalMaxDelay

	default:
		return false
	}
}

// recordSojournLocked updates the Jacobson/Nichols CoDel congestion state machine.
func (c *CoDelShedder) recordSojournLocked(now time.Time, sojourn time.Duration) {
	c.lastSojourn = sojourn

	if sojourn < c.cfg.TargetDelay {
		// Queue delay dropped below target: exit dropping state and reset timer.
		c.firstAboveTime = time.Time{}
		c.dropping = false
		return
	}

	if c.firstAboveTime.IsZero() {
		c.firstAboveTime = now.Add(c.cfg.Interval)
		return
	}

	if !now.Before(c.firstAboveTime) && !c.dropping {
		c.dropping = true
		c.dropCount = 1
		c.dropNext = c.nextDropTime(now, c.dropCount)
	}
}

func (c *CoDelShedder) nextDropTime(now time.Time, count uint64) time.Time {
	if count < 1 {
		count = 1
	}
	delta := time.Duration(float64(c.cfg.Interval) / math.Sqrt(float64(count)))
	if delta < time.Millisecond {
		delta = time.Millisecond
	}
	return now.Add(delta)
}

func (c *CoDelShedder) hasHigherPriorityWaitersLocked(p Priority) bool {
	for hp := PriorityCritical; hp < p; hp++ {
		if len(c.queues[hp]) > 0 {
			return true
		}
	}
	return false
}

func (c *CoDelShedder) queueDepthLocked() int {
	return len(c.queues[0]) + len(c.queues[1]) + len(c.queues[2])
}

func (c *CoDelShedder) peekNextWaiterLocked() *waiter {
	for p := PriorityCritical; p <= PriorityBestEffort; p++ {
		if len(c.queues[p]) > 0 {
			// Adaptive LIFO for BEST_EFFORT under load, FIFO for CRITICAL/NORMAL.
			if p == PriorityBestEffort && c.dropping {
				return c.queues[p][len(c.queues[p])-1]
			}
			return c.queues[p][0]
		}
	}
	return nil
}

func (c *CoDelShedder) popWaiterLocked(p Priority) *waiter {
	q := c.queues[p]
	if len(q) == 0 {
		return nil
	}
	var w *waiter
	if p == PriorityBestEffort && c.dropping {
		w = q[len(q)-1]
		c.queues[p] = q[:len(q)-1]
	} else {
		w = q[0]
		c.queues[p] = q[1:]
	}
	w.removed = true
	return w
}

func (c *CoDelShedder) evictLowerPriorityLocked(incoming Priority) bool {
	// Evict from the lowest priority bucket first (BEST_EFFORT, then NORMAL).
	for lp := PriorityBestEffort; lp > incoming; lp-- {
		q := c.queues[lp]
		if len(q) > 0 {
			victim := q[len(q)-1]
			c.queues[lp] = q[:len(q)-1]
			victim.removed = true
			c.shed[lp]++
			c.preempted++
			victim.ch <- waiterResult{err: ErrLoadShed}
			return true
		}
	}
	return false
}

func (c *CoDelShedder) removeWaiterLocked(target *waiter) {
	q := c.queues[target.priority]
	for i, w := range q {
		if w == target {
			c.queues[target.priority] = append(q[:i], q[i+1:]...)
			target.removed = true
			return
		}
	}
}

func clampPriority(p Priority) Priority {
	if p < PriorityCritical {
		return PriorityCritical
	}
	if p > PriorityBestEffort {
		return PriorityBestEffort
	}
	return p
}
