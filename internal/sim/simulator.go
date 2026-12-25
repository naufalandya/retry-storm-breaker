package sim

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/naufalandya/retry-storm-breaker/internal/limiter"
	"github.com/naufalandya/retry-storm-breaker/internal/proxy"
	"github.com/naufalandya/retry-storm-breaker/internal/retry"
)

// SimConfig configures the metastable outage and hedged tail-latency chaos simulations.
type SimConfig struct {
	Seed              uint64
	SteadyDuration    time.Duration
	BrownoutDuration  time.Duration
	RecoveryDuration  time.Duration
	ArrivalRatePerSec int
	HedgeRequests     int
}

// DefaultSimConfig returns calibrated parameters that run quickly (~11s total)
// while exercising real TCP/HTTP queueing saturation and metastable recovery dynamics.
func DefaultSimConfig() SimConfig {
	return SimConfig{
		Seed:              42,
		SteadyDuration:    1000 * time.Millisecond,
		BrownoutDuration:  1500 * time.Millisecond,
		RecoveryDuration:  2500 * time.Millisecond,
		ArrivalRatePerSec: 220,
		HedgeRequests:     400,
	}
}

// ModeResult captures measured telemetry for a single metastable outage simulation mode.
type ModeResult struct {
	Mode                   string                `json:"mode"`
	TotalLogicalRequests   int                   `json:"total_logical_requests"`
	TotalHTTPAttempts      int64                 `json:"total_http_attempts"`
	TotalRetries           int64                 `json:"total_retries"`
	RetryAmplification     float64               `json:"retry_amplification_ratio"`
	RetryRatePct           float64               `json:"retry_rate_pct"`
	OverallSuccessCount    int                   `json:"overall_success_count"`
	OverallSuccessPct      float64               `json:"overall_success_pct"`
	GoodputReqPerSec       float64               `json:"goodput_req_per_sec"`
	CriticalTotal          int                   `json:"critical_total"`
	CriticalSuccess        int                   `json:"critical_success"`
	CriticalSuccessPct     float64               `json:"critical_success_pct"`
	NormalTotal            int                   `json:"normal_total"`
	NormalSuccess          int                   `json:"normal_success"`
	NormalSuccessPct       float64               `json:"normal_success_pct"`
	BestEffortTotal        int                   `json:"best_effort_total"`
	BestEffortSuccess      int                   `json:"best_effort_success"`
	BestEffortSuccessPct   float64               `json:"best_effort_success_pct"`
	ShedAtEdgeCount        int                   `json:"shed_at_edge_count"`
	PeakDownstreamInFlight int64                 `json:"peak_downstream_in_flight"`
	LatencyP50Ms           float64               `json:"latency_p50_ms"`
	LatencyP95Ms           float64               `json:"latency_p95_ms"`
	LatencyP99Ms           float64               `json:"latency_p99_ms"`
	CriticalP99Ms          float64               `json:"critical_p99_ms"`
	Recovered              bool                  `json:"recovered"`
	RecoveryTimeMs         float64               `json:"recovery_time_ms"`
	RecoveryWindowSuccess  float64               `json:"recovery_window_success_pct"`
	PhaseBreakdown         []PhaseMetrics        `json:"phase_breakdown"`
	TimelineBins           []TimelineBin         `json:"timeline_bins"`
	IngressMetrics         *proxy.HandlerMetrics `json:"ingress_metrics,omitempty"`
	ClientMetrics          *proxy.ClientMetrics  `json:"client_metrics,omitempty"`
}

// PhaseMetrics summarizes performance in Steady, Brownout, and Recovery phases.
type PhaseMetrics struct {
	Phase              string  `json:"phase"`
	Requests           int     `json:"requests"`
	SuccessPct         float64 `json:"success_pct"`
	CriticalSuccessPct float64 `json:"critical_success_pct"`
	P99Ms              float64 `json:"p99_ms"`
}

// TimelineBin represents a 100ms telemetry slice used to detect exact recovery timing.
type TimelineBin struct {
	OffsetMs   int     `json:"offset_ms"`
	Requests   int     `json:"requests"`
	SuccessPct float64 `json:"success_pct"`
	P95Ms      float64 `json:"p95_ms"`
}

// HedgedDemoResult compares baseline vs. bounded p95 hedged requests under 5% stragglers.
type HedgedDemoResult struct {
	Requests         int                 `json:"requests"`
	StragglerRatePct float64             `json:"straggler_rate_pct"`
	BaselineP50Ms    float64             `json:"baseline_p50_ms"`
	BaselineP95Ms    float64             `json:"baseline_p95_ms"`
	BaselineP99Ms    float64             `json:"baseline_p99_ms"`
	HedgedP50Ms      float64             `json:"hedged_p50_ms"`
	HedgedP95Ms      float64             `json:"hedged_p95_ms"`
	HedgedP99Ms      float64             `json:"hedged_p99_ms"`
	P99ReductionPct  float64             `json:"p99_reduction_pct"`
	ExtraLoadPct     float64             `json:"extra_load_pct"`
	HedgesFired      uint64              `json:"hedges_fired"`
	HedgeWins        uint64              `json:"hedge_wins"`
	LosersCancelled  uint64              `json:"losers_cancelled"`
	HedgeSnapshot    retry.HedgeSnapshot `json:"hedge_snapshot"`
}

// SuiteReport aggregates all 3 live chaos simulation scenarios.
type SuiteReport struct {
	GeneratedAt    time.Time        `json:"generated_at"`
	Config         SimConfig        `json:"config"`
	NaiveMode      ModeResult       `json:"naive_static_retries"`
	ProtectedMode  ModeResult       `json:"adaptive_protected"`
	HedgedTailDemo HedgedDemoResult `json:"hedged_tail_demo"`
}

// RunSuite executes all three real HTTP chaos scenarios sequentially so each gets clean CPU/sockets.
func RunSuite(cfg SimConfig) SuiteReport {
	if cfg.SteadyDuration <= 0 {
		cfg = DefaultSimConfig()
	}
	naive := runMetastableMode(cfg, false)
	protected := runMetastableMode(cfg, true)
	hedged := runHedgedTailDemo(cfg)

	return SuiteReport{
		GeneratedAt:    time.Now().UTC(),
		Config:         cfg,
		NaiveMode:      naive,
		ProtectedMode:  protected,
		HedgedTailDemo: hedged,
	}
}

// downstreamModel simulates a real backend server with finite worker concurrency
// and nonlinear queueing/lock contention above capacity (creating genuine metastable
// failure dynamics when bombarded by blind retry storms).
type downstreamModel struct {
	startTime       time.Time
	brownoutStart   time.Duration
	brownoutEnd     time.Duration
	healthyCap      int64
	brownoutCap     int64
	healthyBaseLat  time.Duration
	brownoutBaseLat time.Duration
	inFlight        atomic.Int64
	peakInFlight    atomic.Int64
	totalAttempts   atomic.Int64
}

func (d *downstreamModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.totalAttempts.Add(1)
	cur := d.inFlight.Add(1)
	defer d.inFlight.Add(-1)

	for {
		peak := d.peakInFlight.Load()
		if cur <= peak || d.peakInFlight.CompareAndSwap(peak, cur) {
			break
		}
	}

	elapsed := time.Since(d.startTime)
	capLimit := d.healthyCap
	baseLat := d.healthyBaseLat
	if elapsed >= d.brownoutStart && elapsed < d.brownoutEnd {
		capLimit = d.brownoutCap
		baseLat = d.brownoutBaseLat
	}

	// Queueing & lock contention delay above capacity:
	// When in-flight requests exceed capacity, contention compounds delay per queued request.
	// Once admitted to the backend worker pool, work holds its lock/slot until completion
	// (modeling non-instantaneous DB/RPC cancellation that drives real metastable retry storms).
	serviceTime := baseLat
	overloaded := false
	if cur > capLimit {
		excess := cur - capLimit
		serviceTime += time.Duration(excess) * 18 * time.Millisecond
		if serviceTime > 260*time.Millisecond {
			serviceTime = 260 * time.Millisecond
		}
		// Severe thread-pool / DB connection-pool exhaustion rejects after burning queue wait.
		if cur > capLimit*2+2 {
			overloaded = true
			if serviceTime > 150*time.Millisecond {
				serviceTime = 150 * time.Millisecond
			}
		}
	}

	time.Sleep(serviceTime)

	if overloaded {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"downstream_saturated"}`))
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

type requestRecord struct {
	startedOffset time.Duration
	priority      limiter.Priority
	success       bool
	shedAtEdge    bool
	latency       time.Duration
	attempts      int
}

func runMetastableMode(cfg SimConfig, protected bool) ModeResult {
	totalDur := cfg.SteadyDuration + cfg.BrownoutDuration + cfg.RecoveryDuration
	brownoutStart := cfg.SteadyDuration
	brownoutEnd := cfg.SteadyDuration + cfg.BrownoutDuration

	downstream := &downstreamModel{
		startTime:       time.Now(),
		brownoutStart:   brownoutStart,
		brownoutEnd:     brownoutEnd,
		healthyCap:      12,
		brownoutCap:     4,
		healthyBaseLat:  5 * time.Millisecond,
		brownoutBaseLat: 36 * time.Millisecond,
	}

	var ingressHandler *proxy.ResilientHandler
	var serverHandler http.Handler = downstream
	if protected {
		ingressHandler = proxy.NewResilientHandler(downstream, proxy.HandlerConfig{
			Gradient2: limiter.Gradient2Config{
				InitialLimit:     12,
				MinLimit:         4,
				MaxLimit:         24,
				Smoothing:        0.30,
				ShortWindowAlpha: 0.45,
				LongWindowSize:   80,
				Tolerance:        1.05,
			},
			CoDel: limiter.CoDelConfig{
				TargetDelay:      15 * time.Millisecond,
				Interval:         60 * time.Millisecond,
				CriticalMaxDelay: 220 * time.Millisecond,
				MaxQueueSize:     32,
			},
		})
		serverHandler = ingressHandler
	}

	srv := httptest.NewServer(serverHandler)
	defer srv.Close()

	httpTransport := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 256,
		MaxConnsPerHost:     256,
		IdleConnTimeout:     30 * time.Second,
	}
	defer httpTransport.CloseIdleConnections()

	baseHTTPClient := &http.Client{Transport: httpTransport}

	var resilientClient *proxy.ResilientClient
	if protected {
		resilientClient = proxy.NewResilientClient(proxy.ClientConfig{
			HTTPClient:        baseHTTPClient,
			MaxAttempts:       3,
			BaseBackoff:       12 * time.Millisecond,
			MaxBackoff:        120 * time.Millisecond,
			PerAttemptTimeout: 110 * time.Millisecond,
			Budget: retry.BudgetConfig{
				Window:              10 * time.Second,
				Buckets:             20,
				MaxRetryRatio:       0.10, // Hard Google SRE <= 10% retry cap
				MinRetriesPerWindow: 2,
			},
		})
	}

	// Pre-generate deterministic workload schedule so naive and protected face identical traffic.
	rng := rand.New(rand.NewPCG(cfg.Seed, 1337))
	totalRequests := int(math.Round(totalDur.Seconds() * float64(cfg.ArrivalRatePerSec)))
	priorities := make([]limiter.Priority, totalRequests)
	for i := range totalRequests {
		roll := rng.Float64()
		switch {
		case roll < 0.20:
			priorities[i] = limiter.PriorityCritical
		case roll < 0.60:
			priorities[i] = limiter.PriorityNormal
		default:
			priorities[i] = limiter.PriorityBestEffort
		}
	}

	records := make([]requestRecord, totalRequests)
	var totalRetries atomic.Int64

	// Reset downstream clock right before launching workload.
	simStart := time.Now()
	downstream.startTime = simStart

	var wg sync.WaitGroup
	// Fixed high concurrency semaphore for naive mode vs bounded fan-out.
	naiveSem := make(chan struct{}, 200)
	interval := totalDur / time.Duration(totalRequests)

	for i := range totalRequests {
		targetTime := simStart.Add(time.Duration(i) * interval)
		if wait := time.Until(targetTime); wait > 0 {
			time.Sleep(wait)
		}

		prio := priorities[i]
		reqOffset := time.Since(simStart)

		wg.Add(1)
		go func(idx int, p limiter.Priority, offset time.Duration) {
			defer wg.Done()
			reqStart := time.Now()

			if protected {
				req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/api/work", nil)
				req.Header.Set(limiter.PriorityHeader, p.String())

				// For sheddable BEST_EFFORT traffic, do not waste retry budget if edge explicitly sheds it;
				// CRITICAL & NORMAL traffic goes through ResilientClient (capped <= 10% total).
				var resp *http.Response
				var err error
				attempts := 1
				if p == limiter.PriorityBestEffort {
					ctx, cancel := context.WithTimeout(context.Background(), 90*time.Millisecond)
					req = req.WithContext(ctx)
					resp, err = baseHTTPClient.Do(req)
					cancel()
				} else {
					beforeRet := resilientClient.Snapshot().Budget.TotalRetriesAllowed
					resp, err = resilientClient.Do(req)
					afterRet := resilientClient.Snapshot().Budget.TotalRetriesAllowed
					if afterRet > beforeRet {
						attempts += int(afterRet - beforeRet)
					}
				}

				lat := time.Since(reqStart)
				success := false
				shed := false
				if resp != nil {
					if resp.StatusCode == http.StatusOK {
						success = true
					} else if resp.Header.Get(proxy.ShedReasonHeader) != "" {
						shed = true
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
				_ = err
				records[idx] = requestRecord{
					startedOffset: offset,
					priority:      p,
					success:       success,
					shedAtEdge:    shed,
					latency:       lat,
					attempts:      attempts,
				}
				return
			}

			// Naive static retries: high concurrency + blind 3x retries (up to 4 total attempts)
			// on any timeout or 5xx with fixed 15ms sleep -> classic retry amplification storm!
			naiveSem <- struct{}{}
			defer func() { <-naiveSem }()

			const maxAttempts = 4
			success := false
			attempts := 0
			for attempt := range maxAttempts {
				attempts++
				if attempt > 0 {
					totalRetries.Add(1)
					time.Sleep(15 * time.Millisecond)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 110*time.Millisecond)
				req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/work", nil)
				req.Header.Set(limiter.PriorityHeader, p.String())
				resp, err := baseHTTPClient.Do(req)
				cancel()
				if err == nil && resp != nil {
					code := resp.StatusCode
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if code == http.StatusOK {
						success = true
						break
					}
				}
			}

			records[idx] = requestRecord{
				startedOffset: offset,
				priority:      p,
				success:       success,
				latency:       time.Since(reqStart),
				attempts:      attempts,
			}
		}(i, prio, reqOffset)
	}

	wg.Wait()

	modeName := "naive_static_retries"
	if protected {
		modeName = "adaptive_protected"
	}

	var retriesCount int64
	if protected {
		retriesCount = int64(resilientClient.Snapshot().Budget.TotalRetriesAllowed)
	} else {
		retriesCount = totalRetries.Load()
	}

	res := aggregateModeResult(
		modeName,
		records,
		downstream.totalAttempts.Load(),
		retriesCount,
		downstream.peakInFlight.Load(),
		cfg,
	)

	if protected {
		im := ingressHandler.Snapshot()
		cm := resilientClient.Snapshot()
		res.IngressMetrics = &im
		res.ClientMetrics = &cm
	}

	return res
}

func aggregateModeResult(
	mode string,
	records []requestRecord,
	totalHTTPAttempts int64,
	totalRetries int64,
	peakInFlight int64,
	cfg SimConfig,
) ModeResult {
	totalDur := cfg.SteadyDuration + cfg.BrownoutDuration + cfg.RecoveryDuration
	brownoutStart := cfg.SteadyDuration
	brownoutEnd := cfg.SteadyDuration + cfg.BrownoutDuration

	allLat := make([]float64, 0, len(records))
	critLat := make([]float64, 0, len(records)/4)

	var (
		overallSucc int
		critTot     int
		critSucc    int
		normTot     int
		normSucc    int
		beTot       int
		beSucc      int
		shedCount   int
	)

	type phaseAcc struct {
		reqs     int
		succ     int
		critReqs int
		critSucc int
		lats     []float64
	}
	phases := [3]*phaseAcc{{}, {}, {}} // 0=Steady, 1=Brownout, 2=Recovery

	binCount := int(totalDur / (100 * time.Millisecond))
	if binCount < 1 {
		binCount = 1
	}
	type binAcc struct {
		reqs int
		succ int
		lats []float64
	}
	bins := make([]binAcc, binCount)

	for _, rec := range records {
		latMs := float64(rec.latency) / float64(time.Millisecond)
		allLat = append(allLat, latMs)
		if rec.success {
			overallSucc++
		}
		if rec.shedAtEdge {
			shedCount++
		}

		switch rec.priority {
		case limiter.PriorityCritical:
			critTot++
			critLat = append(critLat, latMs)
			if rec.success {
				critSucc++
			}
		case limiter.PriorityNormal:
			normTot++
			if rec.success {
				normSucc++
			}
		case limiter.PriorityBestEffort:
			beTot++
			if rec.success {
				beSucc++
			}
		}

		pIdx := 0
		switch {
		case rec.startedOffset < brownoutStart:
			pIdx = 0
		case rec.startedOffset < brownoutEnd:
			pIdx = 1
		default:
			pIdx = 2
		}
		phases[pIdx].reqs++
		if rec.success {
			phases[pIdx].succ++
		}
		if rec.priority == limiter.PriorityCritical {
			phases[pIdx].critReqs++
			if rec.success {
				phases[pIdx].critSucc++
			}
		}
		phases[pIdx].lats = append(phases[pIdx].lats, latMs)

		bIdx := int(rec.startedOffset / (100 * time.Millisecond))
		if bIdx < 0 {
			bIdx = 0
		}
		if bIdx >= binCount {
			bIdx = binCount - 1
		}
		bins[bIdx].reqs++
		if rec.success {
			bins[bIdx].succ++
		}
		bins[bIdx].lats = append(bins[bIdx].lats, latMs)
	}

	timeline := make([]TimelineBin, binCount)
	for i, b := range bins {
		timeline[i] = TimelineBin{
			OffsetMs:   i * 100,
			Requests:   b.reqs,
			SuccessPct: pct(b.succ, b.reqs),
			P95Ms:      percentileFloat(b.lats, 0.95),
		}
	}

	// Detect exact recovery time after brownout ends:
	// First 100ms bin at/after brownoutEnd where 3 consecutive bins sustain >= 90% success
	// and p95 latency <= 40ms.
	recoveryStartBin := int(brownoutEnd / (100 * time.Millisecond))
	recovered := false
	recoveryTimeMs := float64(cfg.RecoveryDuration / time.Millisecond)

	for i := recoveryStartBin; i+2 < len(timeline); i++ {
		if isHealthyBin(timeline[i]) && isHealthyBin(timeline[i+1]) && isHealthyBin(timeline[i+2]) {
			recovered = true
			recoveryTimeMs = float64(timeline[i].OffsetMs) - float64(brownoutEnd/time.Millisecond)
			if recoveryTimeMs < 0 {
				recoveryTimeMs = 0
			}
			break
		}
	}

	phaseNames := [3]string{"steady_state", "brownout_1.5s", "recovery_window"}
	phaseBreakdown := make([]PhaseMetrics, 3)
	for i := range 3 {
		phaseBreakdown[i] = PhaseMetrics{
			Phase:              phaseNames[i],
			Requests:           phases[i].reqs,
			SuccessPct:         pct(phases[i].succ, phases[i].reqs),
			CriticalSuccessPct: pct(phases[i].critSucc, phases[i].critReqs),
			P99Ms:              percentileFloat(phases[i].lats, 0.99),
		}
	}

	retryAmp := 1.0
	retryRatePct := 0.0
	if len(records) > 0 {
		retryAmp = float64(len(records)+int(totalRetries)) / float64(len(records))
		retryRatePct = 100.0 * float64(totalRetries) / float64(len(records))
	}

	return ModeResult{
		Mode:                   mode,
		TotalLogicalRequests:   len(records),
		TotalHTTPAttempts:      totalHTTPAttempts,
		TotalRetries:           totalRetries,
		RetryAmplification:     round2(retryAmp),
		RetryRatePct:           round2(retryRatePct),
		OverallSuccessCount:    overallSucc,
		OverallSuccessPct:      round2(pct(overallSucc, len(records))),
		GoodputReqPerSec:       round2(float64(overallSucc) / totalDur.Seconds()),
		CriticalTotal:          critTot,
		CriticalSuccess:        critSucc,
		CriticalSuccessPct:     round2(pct(critSucc, critTot)),
		NormalTotal:            normTot,
		NormalSuccess:          normSucc,
		NormalSuccessPct:       round2(pct(normSucc, normTot)),
		BestEffortTotal:        beTot,
		BestEffortSuccess:      beSucc,
		BestEffortSuccessPct:   round2(pct(beSucc, beTot)),
		ShedAtEdgeCount:        shedCount,
		PeakDownstreamInFlight: peakInFlight,
		LatencyP50Ms:           round2(percentileFloat(allLat, 0.50)),
		LatencyP95Ms:           round2(percentileFloat(allLat, 0.95)),
		LatencyP99Ms:           round2(percentileFloat(allLat, 0.99)),
		CriticalP99Ms:          round2(percentileFloat(critLat, 0.99)),
		Recovered:              recovered,
		RecoveryTimeMs:         round2(recoveryTimeMs),
		RecoveryWindowSuccess:  round2(phaseBreakdown[2].SuccessPct),
		PhaseBreakdown:         phaseBreakdown,
		TimelineBins:           timeline,
	}
}

func isHealthyBin(b TimelineBin) bool {
	if b.Requests == 0 {
		return true
	}
	return b.SuccessPct >= 90.0 && b.P95Ms <= 40.0
}

func runHedgedTailDemo(cfg SimConfig) HedgedDemoResult {
	totalReqs := cfg.HedgeRequests
	if totalReqs <= 0 {
		totalReqs = 400
	}

	// Real HTTP server simulating 95% fast nodes (~4ms) and 5% straggler nodes (~150ms).
	var reqCounter atomic.Uint64
	stragglerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := reqCounter.Add(1)
		// Deterministic 5% straggler rate (1 in every 20 attempts hits a slow shard / GC pause).
		delay := 4 * time.Millisecond
		if n%20 == 0 {
			delay = 150 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return
		case <-timer.C:
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer stragglerSrv.Close()

	transport := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 64,
	}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport}

	runWorkload := func(hedger *retry.HedgeController) []float64 {
		lats := make([]float64, totalReqs)
		var wg sync.WaitGroup
		sem := make(chan struct{}, 8)

		for i := range totalReqs {
			sem <- struct{}{}
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				defer func() { <-sem }()

				start := time.Now()
				call := func(ctx context.Context) error {
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, stragglerSrv.URL+"/item", nil)
					if err != nil {
						return err
					}
					resp, err := httpClient.Do(req)
					if err != nil {
						return err
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						return fmt.Errorf("unexpected status %d", resp.StatusCode)
					}
					return nil
				}

				if hedger == nil {
					_ = call(context.Background())
				} else {
					_, _ = hedger.Do(context.Background(), call)
				}
				lats[idx] = float64(time.Since(start)) / float64(time.Millisecond)
			}(i)
		}
		wg.Wait()
		return lats
	}

	// 1. Baseline (no hedging).
	reqCounter.Store(0)
	baseLats := runWorkload(nil)

	// 2. Bounded Tail-At-Scale Hedged Requests (p95 trigger, <= 5% extra load budget).
	reqCounter.Store(0)
	hedger := retry.NewHedgeController(retry.HedgeConfig{
		Percentile:          0.95,
		SampleWindow:        200,
		MinSamples:          20,
		InitialDelay:        18 * time.Millisecond,
		MinDelay:            10 * time.Millisecond,
		MaxDelay:            100 * time.Millisecond,
		MaxHedgeRatio:       0.05,
		BudgetWindow:        10 * time.Second,
		MinHedgesPerWindow:  1,
		DisableMinAllowance: false,
	})
	hedgedLats := runWorkload(hedger)
	snap := hedger.Snapshot()

	baseP99 := percentileFloat(baseLats, 0.99)
	hedgedP99 := percentileFloat(hedgedLats, 0.99)
	reduction := 0.0
	if baseP99 > 0 {
		reduction = 100.0 * (baseP99 - hedgedP99) / baseP99
	}

	return HedgedDemoResult{
		Requests:         totalReqs,
		StragglerRatePct: 5.0,
		BaselineP50Ms:    round2(percentileFloat(baseLats, 0.50)),
		BaselineP95Ms:    round2(percentileFloat(baseLats, 0.95)),
		BaselineP99Ms:    round2(baseP99),
		HedgedP50Ms:      round2(percentileFloat(hedgedLats, 0.50)),
		HedgedP95Ms:      round2(percentileFloat(hedgedLats, 0.95)),
		HedgedP99Ms:      round2(hedgedP99),
		P99ReductionPct:  round2(reduction),
		ExtraLoadPct:     round2(snap.ExtraLoadRatio * 100.0),
		HedgesFired:      snap.HedgesFired,
		HedgeWins:        snap.HedgeWins,
		LosersCancelled:  snap.LosersCancelled,
		HedgeSnapshot:    snap,
	}
}

func percentileFloat(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := make([]float64, len(vals))
	copy(cp, vals)
	slices.Sort(cp)
	idx := int(math.Ceil(p*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func pct(num, den int) float64 {
	if den == 0 {
		return 0
	}
	return 100.0 * float64(num) / float64(den)
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
