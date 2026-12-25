package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/naufalandya/retry-storm-breaker/internal/limiter"
	"github.com/naufalandya/retry-storm-breaker/internal/retry"
)

// ShedReasonHeader reports why a request was rejected at the resilience boundary.
const ShedReasonHeader = "X-Shed-Reason"

// HandlerConfig configures the ingress ResilientHandler middleware.
type HandlerConfig struct {
	Gradient2 limiter.Gradient2Config
	CoDel     limiter.CoDelConfig
	// RetryAfterHeader is returned with 503 responses. Defaults to "1".
	RetryAfterHeader string
}

// HandlerMetrics captures live telemetry from a ResilientHandler.
type HandlerMetrics struct {
	TotalRequests uint64                    `json:"total_requests"`
	Succeeded     uint64                    `json:"succeeded"`
	ServerErrors  uint64                    `json:"server_errors"`
	ShedRequests  uint64                    `json:"shed_requests"`
	Gradient2     limiter.Gradient2Snapshot `json:"gradient2"`
	CoDel         limiter.CoDelSnapshot     `json:"codel"`
}

// ResilientHandler wraps an http.Handler with Gradient2 adaptive concurrency limiting
// and CoDel priority-aware load shedding.
type ResilientHandler struct {
	next       http.Handler
	limiter    *limiter.Gradient2
	shedder    *limiter.CoDelShedder
	retryAfter string

	totalRequests atomic.Uint64
	succeeded     atomic.Uint64
	serverErrors  atomic.Uint64
	shedRequests  atomic.Uint64
}

// NewResilientHandler builds an HTTP resilience middleware handler.
func NewResilientHandler(next http.Handler, cfg HandlerConfig) *ResilientHandler {
	g2 := limiter.NewGradient2(cfg.Gradient2)
	codel := limiter.NewCoDelShedder(g2, cfg.CoDel)
	retryAfter := cfg.RetryAfterHeader
	if retryAfter == "" {
		retryAfter = "1"
	}
	return &ResilientHandler{
		next:       next,
		limiter:    g2,
		shedder:    codel,
		retryAfter: retryAfter,
	}
}

// PriorityFromRequest extracts the request priority from the X-Request-Priority HTTP header.
func PriorityFromRequest(r *http.Request) limiter.Priority {
	if r == nil {
		return limiter.PriorityNormal
	}
	return limiter.ParsePriority(r.Header.Get(limiter.PriorityHeader))
}

// ServeHTTP enforces CoDel priority queueing and Gradient2 concurrency limits on ingress.
func (h *ResilientHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.totalRequests.Add(1)
	priority := PriorityFromRequest(r)

	permit, err := h.shedder.Admit(r.Context(), priority)
	if err != nil {
		h.shedRequests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", h.retryAfter)
		if errors.Is(err, limiter.ErrLoadShed) {
			w.Header().Set(ShedReasonHeader, "codel_load_shed")
		} else {
			w.Header().Set(ShedReasonHeader, "context_canceled")
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"service_overloaded","shed":true}`))
		return
	}

	rec := &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}
	start := time.Now()
	defer func() {
		rtt := time.Since(start)
		if r := recover(); r != nil {
			h.serverErrors.Add(1)
			permit.OnDrop(rtt)
			panic(r)
		}
		switch {
		case rec.statusCode >= 500:
			h.serverErrors.Add(1)
			permit.OnDrop(rtt)
		case rec.statusCode >= 400:
			h.succeeded.Add(1)
			permit.OnIgnore()
		default:
			h.succeeded.Add(1)
			permit.OnSuccess(rtt)
		}
	}()

	h.next.ServeHTTP(rec, r)
}

// Snapshot returns a point-in-time metrics view of the handler.
func (h *ResilientHandler) Snapshot() HandlerMetrics {
	return HandlerMetrics{
		TotalRequests: h.totalRequests.Load(),
		Succeeded:     h.succeeded.Load(),
		ServerErrors:  h.serverErrors.Load(),
		ShedRequests:  h.shedRequests.Load(),
		Gradient2:     h.limiter.Snapshot(),
		CoDel:         h.shedder.Snapshot(),
	}
}

// MetricsHandler returns an http.Handler serving JSON telemetry for /metrics.
func (h *ResilientHandler) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(h.Snapshot())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

func (sr *statusRecorder) WriteHeader(code int) {
	if !sr.wroteHeader {
		sr.statusCode = code
		sr.wroteHeader = true
		sr.ResponseWriter.WriteHeader(code)
	}
}

func (sr *statusRecorder) Write(b []byte) (int, error) {
	if !sr.wroteHeader {
		sr.WriteHeader(http.StatusOK)
	}
	return sr.ResponseWriter.Write(b)
}

// ClientConfig configures the outbound ResilientClient.
type ClientConfig struct {
	HTTPClient        *http.Client
	MaxAttempts       int
	BaseBackoff       time.Duration
	MaxBackoff        time.Duration
	Budget            retry.BudgetConfig
	EnableHedging     bool
	Hedge             retry.HedgeConfig
	EnableLimiter     bool
	Gradient2         limiter.Gradient2Config
	PerAttemptTimeout time.Duration
}

func (c *ClientConfig) applyDefaults() {
	if c.HTTPClient == nil {
		c.HTTPClient = &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:        256,
				MaxIdleConnsPerHost: 256,
				IdleConnTimeout:     60 * time.Second,
			},
		}
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 3
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = 10 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 200 * time.Millisecond
	}
}

// ClientMetrics captures outbound resilience client telemetry.
type ClientMetrics struct {
	Budget    retry.BudgetSnapshot       `json:"budget"`
	Hedge     *retry.HedgeSnapshot       `json:"hedge,omitempty"`
	Gradient2 *limiter.Gradient2Snapshot `json:"gradient2,omitempty"`
}

// ResilientClient wraps an *http.Client with an SRE sliding-window retry budget,
// Full Jitter exponential backoff, optional Gradient2 client-side concurrency limiting,
// and optional Tail-At-Scale hedged requests for idempotent reads.
type ResilientClient struct {
	cfg     ClientConfig
	budget  *retry.Budget
	hedge   *retry.HedgeController
	limiter *limiter.Gradient2
}

// NewResilientClient constructs a ResilientClient.
func NewResilientClient(cfg ClientConfig) *ResilientClient {
	cfg.applyDefaults()
	rc := &ResilientClient{
		cfg:    cfg,
		budget: retry.NewBudget(cfg.Budget),
	}
	if cfg.EnableHedging {
		rc.hedge = retry.NewHedgeController(cfg.Hedge)
	}
	if cfg.EnableLimiter {
		rc.limiter = limiter.NewGradient2(cfg.Gradient2)
	}
	return rc
}

// ErrClientConcurrencyLimited is returned when client-side Gradient2 rejects an outbound call.
var ErrClientConcurrencyLimited = errors.New("client concurrency limit reached")

// Do executes an HTTP request with retry budgeting, full-jitter backoff, and optional hedging.
func (c *ResilientClient) Do(req *http.Request) (*http.Response, error) {
	// Snapshot body bytes if present so retries/hedges can safely replay the request body.
	var bodyBytes []byte
	if req.Body != nil && req.Body != http.NoBody && req.GetBody == nil {
		var err error
		bodyBytes, err = io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
	}

	buildReq := func(ctx context.Context) (*http.Request, error) {
		cloned := req.Clone(ctx)
		cloned.RequestURI = ""
		if req.GetBody != nil {
			b, err := req.GetBody()
			if err != nil {
				return nil, err
			}
			cloned.Body = b
		} else if bodyBytes != nil {
			cloned.Body = io.NopCloser(bytes.NewReader(bodyBytes))
			cloned.ContentLength = int64(len(bodyBytes))
		}
		return cloned, nil
	}

	// Idempotent GET requests with hedging enabled use Tail-At-Scale hedging.
	if c.hedge != nil && isIdempotent(req) {
		resp, _, err := retry.DoHedged(req.Context(), c.hedge, func(callCtx context.Context) (*http.Response, error) {
			return c.doSingleAttempt(callCtx, buildReq)
		})
		return resp, err
	}

	c.budget.RecordRequest()

	var lastResp *http.Response
	var lastErr error

	for attempt := range c.cfg.MaxAttempts {
		if attempt > 0 {
			if !c.budget.AllowRetry() {
				break
			}
			sleep := retry.FullJitterBackoff(attempt-1, c.cfg.BaseBackoff, c.cfg.MaxBackoff)
			if sleep > 0 {
				t := time.NewTimer(sleep)
				select {
				case <-t.C:
				case <-req.Context().Done():
					t.Stop()
					if lastResp != nil {
						_, _ = io.Copy(io.Discard, lastResp.Body)
						_ = lastResp.Body.Close()
					}
					return nil, req.Context().Err()
				}
			}
		}

		resp, err := c.doSingleAttempt(req.Context(), buildReq)
		if err == nil && !isRetryableStatus(resp.StatusCode) {
			return resp, nil
		}

		if lastResp != nil {
			_, _ = io.Copy(io.Discard, lastResp.Body)
			_ = lastResp.Body.Close()
		}
		lastResp = resp
		lastErr = err

		if req.Context().Err() != nil {
			break
		}
	}

	return lastResp, lastErr
}

func (c *ResilientClient) doSingleAttempt(
	ctx context.Context,
	buildReq func(context.Context) (*http.Request, error),
) (*http.Response, error) {
	var lease *limiter.Lease
	if c.limiter != nil {
		var ok bool
		lease, ok = c.limiter.TryAcquire()
		if !ok {
			return nil, ErrClientConcurrencyLimited
		}
	}

	attemptCtx := ctx
	var cancel context.CancelFunc
	if c.cfg.PerAttemptTimeout > 0 {
		attemptCtx, cancel = context.WithTimeout(ctx, c.cfg.PerAttemptTimeout)
		defer cancel()
	}

	cloned, err := buildReq(attemptCtx)
	if err != nil {
		if lease != nil {
			lease.OnIgnore()
		}
		return nil, err
	}

	start := time.Now()
	resp, err := c.cfg.HTTPClient.Do(cloned)
	rtt := time.Since(start)

	if lease != nil {
		switch {
		case err != nil:
			lease.OnDrop(rtt)
		case resp.StatusCode >= 500:
			lease.OnDrop(rtt)
		case resp.StatusCode >= 400:
			lease.OnIgnore()
		default:
			lease.OnSuccess(rtt)
		}
	}

	return resp, err
}

// Snapshot returns client-side retry budget, hedging, and limiter metrics.
func (c *ResilientClient) Snapshot() ClientMetrics {
	m := ClientMetrics{
		Budget: c.budget.Snapshot(),
	}
	if c.hedge != nil {
		hs := c.hedge.Snapshot()
		m.Hedge = &hs
	}
	if c.limiter != nil {
		gs := c.limiter.Snapshot()
		m.Gradient2 = &gs
	}
	return m
}

func isRetryableStatus(code int) bool {
	return code == http.StatusTooManyRequests ||
		code == http.StatusInternalServerError ||
		code == http.StatusBadGateway ||
		code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout
}

func isIdempotent(r *http.Request) bool {
	if r.Header.Get("X-Idempotent") == "true" {
		return true
	}
	return r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions
}

// ProxyConfig configures the full ingress+egress resilience reverse proxy.
type ProxyConfig struct {
	Upstream *url.URL
	Handler  HandlerConfig
	Client   ClientConfig
}

// ReverseProxy combines ResilientHandler (Gradient2 + CoDel) on ingress with
// ResilientClient (SRE Retry Budget + Full Jitter + optional Hedging) on egress,
// exposing combined JSON telemetry at /metrics.
type ReverseProxy struct {
	handler *ResilientHandler
	client  *ResilientClient
	mux     *http.ServeMux
}

// NewReverseProxy creates a production HTTP reverse proxy wired with full retry-storm defenses.
func NewReverseProxy(cfg ProxyConfig) *ReverseProxy {
	client := NewResilientClient(cfg.Client)

	rp := httputil.NewSingleHostReverseProxy(cfg.Upstream)
	rp.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return client.Do(req)
	})
	rp.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, err error) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"upstream_unavailable"}`))
	}

	handler := NewResilientHandler(rp, cfg.Handler)

	p := &ReverseProxy{
		handler: handler,
		client:  client,
		mux:     http.NewServeMux(),
	}
	p.mux.HandleFunc("/metrics", p.serveMetrics)
	p.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	p.mux.Handle("/", handler)
	return p
}

// ServeHTTP dispatches /metrics, /healthz, or proxied traffic.
func (p *ReverseProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mux.ServeHTTP(w, r)
}

type proxyMetricsPayload struct {
	Ingress HandlerMetrics `json:"ingress"`
	Egress  ClientMetrics  `json:"egress"`
}

func (p *ReverseProxy) serveMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(proxyMetricsPayload{
		Ingress: p.handler.Snapshot(),
		Egress:  p.client.Snapshot(),
	})
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
