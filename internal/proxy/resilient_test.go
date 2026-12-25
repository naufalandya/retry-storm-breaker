package proxy

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/naufalandya/retry-storm-breaker/internal/limiter"
	"github.com/naufalandya/retry-storm-breaker/internal/retry"
)

func TestResilientHandlerShedsOverloadAndExposesMetrics(t *testing.T) {
	gate := make(chan struct{})
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			<-gate
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	rh := NewResilientHandler(backend, HandlerConfig{
		Gradient2: limiter.Gradient2Config{
			InitialLimit: 1,
			MinLimit:     1,
			MaxLimit:     1,
		},
		CoDel: limiter.CoDelConfig{
			TargetDelay:  5 * time.Millisecond,
			Interval:     10 * time.Millisecond,
			MaxQueueSize: 1,
		},
	})

	mux := http.NewServeMux()
	mux.Handle("/metrics", rh.MetricsHandler())
	mux.Handle("/", rh)

	srv := httptest.NewServer(mux)
	defer srv.Close()

	// Occupy the single in-flight slot and queue slot.
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		resp, err := http.Get(srv.URL + "/slow")
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/slow", nil)
		req.Header.Set(limiter.PriorityHeader, "critical")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()

	time.Sleep(35 * time.Millisecond)

	// Send a BEST_EFFORT request — should be shed cleanly with 503 + X-Shed-Reason.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/fast", nil)
	req.Header.Set(limiter.PriorityHeader, "best_effort")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("unexpected http error: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when overloaded, got %d", resp.StatusCode)
	}
	if resp.Header.Get(ShedReasonHeader) != "codel_load_shed" {
		t.Fatalf("expected X-Shed-Reason=codel_load_shed, got %q", resp.Header.Get(ShedReasonHeader))
	}

	close(gate)
	<-done1
	<-done2

	// Verify /metrics returns valid JSON telemetry.
	mResp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("metrics request failed: %v", err)
	}
	defer mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", mResp.StatusCode)
	}
	var metrics HandlerMetrics
	if err := json.NewDecoder(mResp.Body).Decode(&metrics); err != nil {
		t.Fatalf("failed to decode /metrics JSON: %v", err)
	}
	if metrics.ShedRequests == 0 || metrics.TotalRequests < 3 {
		t.Fatalf("unexpected metrics counters: %+v", metrics)
	}
}

func TestResilientClientBoundedRetryAndReverseProxy(t *testing.T) {
	var attempts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"recovered":true}`))
	}))
	defer upstream.Close()

	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}

	rp := NewReverseProxy(ProxyConfig{
		Upstream: target,
		Client: ClientConfig{
			MaxAttempts: 3,
			BaseBackoff: 5 * time.Millisecond,
			MaxBackoff:  20 * time.Millisecond,
			Budget: retry.BudgetConfig{
				MaxRetryRatio:       0.10,
				MinRetriesPerWindow: 2,
			},
		},
	})
	proxySrv := httptest.NewServer(rp)
	defer proxySrv.Close()

	resp, err := http.Get(proxySrv.URL + "/checkout")
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 after budgeted retry, got %d (%s)", resp.StatusCode, string(body))
	}
	if attempts.Load() != 2 {
		t.Fatalf("expected 2 upstream attempts (1 initial + 1 retry), got %d", attempts.Load())
	}

	// Verify /healthz and /metrics on ReverseProxy.
	hResp, err := http.Get(proxySrv.URL + "/healthz")
	if err != nil || hResp.StatusCode != http.StatusOK {
		t.Fatalf("healthz failed: err=%v resp=%v", err, hResp)
	}
	_ = hResp.Body.Close()

	mResp, err := http.Get(proxySrv.URL + "/metrics")
	if err != nil || mResp.StatusCode != http.StatusOK {
		t.Fatalf("metrics failed: err=%v resp=%v", err, mResp)
	}
	_ = mResp.Body.Close()
}
