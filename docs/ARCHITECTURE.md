# Architecture

`retry-storm-breaker` separates pure closed-loop congestion and retry algorithms from HTTP transport adapters, chaos simulation harnesses, and CLI wiring.

## Layer Boundaries

Dependencies flow strictly inward toward pure, transport-agnostic algorithm packages. These boundaries are verified automatically on every test run by [`internal/arch_test.go`](../internal/arch_test.go) using Go's `go/parser` and `go/token` AST packages.

```mermaid
flowchart TD
    CMD["cmd/retry-storm-breaker (CLI: simulate, serve, version)"] --> PROXY["internal/proxy (HTTP Middleware, Client, ReverseProxy)"]
    CMD --> SIM["internal/sim (Live httptest Chaos Simulator & Reports)"]
    CMD --> LIM["internal/limiter (Gradient2 & CoDel Algorithms)"]
    CMD --> RET["internal/retry (SRE Retry Budget, Backoff & Hedging)"]
    SIM --> PROXY
    SIM --> LIM
    SIM --> RET
    PROXY --> LIM
    PROXY --> RET
```

| Layer | Package | Responsibilities | Allowed Internal Imports |
|---|---|---|---|
| Core Ingress Algorithms | `internal/limiter` | Netflix `Gradient2` concurrency limiter, Jacobson/Nichols `CoDelShedder` priority queue, `Priority` domain type | None (stdlib only, no `net/http`) |
| Core Egress Algorithms | `internal/retry` | Sliding-window SRE `Budget`, Full Jitter exponential backoff, generic Tail-At-Scale `HedgeController` / `DoHedged` | None (stdlib only, no `net/http`) |
| HTTP Transport Adapter | `internal/proxy` | `ResilientHandler`, `ResilientClient`, `ReverseProxy`, `PriorityFromRequest`, `/metrics` & `/healthz` endpoints | `internal/limiter`, `internal/retry` |
| Chaos Simulator | `internal/sim` | Real `httptest` metastable brownout model, naive vs. protected runner, straggler hedge demo, report generation | `internal/limiter`, `internal/retry`, `internal/proxy` |
| CLI | `cmd/retry-storm-breaker` | `simulate`, `serve`, and `version` subcommands | `internal/limiter`, `internal/retry`, `internal/proxy`, `internal/sim` |

Both core algorithm packages (`internal/limiter` and `internal/retry`) are completely independent of each other and of `net/http`, allowing them to be embedded in gRPC interceptors, worker pools, or custom RPC frameworks without dragging in HTTP dependencies.

## Control Loop Flow

```mermaid
flowchart LR
    Caller["Upstream Caller"] --> Client["proxy.ResilientClient"]
    subgraph Egress["Egress Control (internal/retry)"]
        Client -->|"Idempotent GET/HEAD"| Hedge["HedgeController (p95 Trigger, <= 5% Cap)"]
        Client -->|"General Requests"| Budget["SRE Budget (<= 10% Ratio + Full Jitter)"]
    end
    Hedge --> Handler["proxy.ResilientHandler"]
    Budget --> Handler
    subgraph Ingress["Ingress Control (internal/limiter)"]
        Handler -->|"PriorityFromRequest"| CoDel["CoDelShedder (CRITICAL > NORMAL > BEST_EFFORT)"]
        CoDel -->|"Shed (503 + X-Shed-Reason)"| Reject["Fast Edge Reject"]
        CoDel -->|"Admitted Permit"| G2["Gradient2 Limiter (longRTT / shortRTT)"]
    end
    G2 --> Downstream["Downstream Service"]
    Downstream -->|"RTT / Status (2xx, 4xx, 5xx)"| G2
```

## Key Invariants

1. **Bounded Retry Amplification**: `retry.Budget` tracks initial requests and granted retries in a fixed-size ring buffer across `Window`. Retries are strictly denied once `windowRetries + 1 > max(floor(windowRequests * MaxRetryRatio), MinRetriesPerWindow)`, capping steady-state retry amplification at `1 + MaxRetryRatio` (default `1.10x`).
2. **Idempotent Concurrency Lease Accounting**: `limiter.Lease` guards completion via `atomic.Bool.CompareAndSwap`, ensuring `OnSuccess`, `OnDrop`, or `OnIgnore` decrements `inFlight` at most once and never corrupts concurrency accounting even under panics or duplicate calls.
3. **Priority Preservation & Bounded Queueing**: `CoDelShedder` dispatches queued waiters in strict `CRITICAL > NORMAL > BEST_EFFORT` order. When `MaxQueueSize` is reached, higher-priority arrivals preempt lower-priority waiters (`ErrLoadShed`). Context cancellation removes waiters cleanly or drains and releases any concurrently granted lease without leaking slots.
4. **Queueing-Induced Concurrency Contraction**: `Gradient2` compares a fast short-window RTT EWMA against a slow upward-damped baseline `longRTT` (`gradient = clamp(tolerance * longRTT / shortRTT, minGradient, maxGradient)`). When downstream queues build up, `shortRTT` spikes above `longRTT` and shrinks the concurrency limit toward `MinLimit`; upward growth requires both healthy gradient (`>= 0.95`) and active utilization (`>= 50%` of limit) to avoid idle limit drift.
5. **Bounded Hedging with Immediate Cancellation**: `DoHedged` triggers a secondary request only for idempotent calls whose primary exceeds the empirical `p95` threshold and only when the `<= 5%` hedge budget permits. Whichever attempt succeeds first cancels the loser's `context.Context` immediately.

## Failure Modes and Design Trade-Offs

| Failure Mode / Choice | Design Decision | Trade-Off |
|---|---|---|
| **Upward baseline drift during sustained brownouts** | `Gradient2` caps upward `longRTT` sample influence at `2x` the current baseline while adapting faster downward on recovery. | Prevents a prolonged brownout from resetting the baseline to overloaded latencies; if a backend undergoes a permanent 5x hardware slowdown, baseline convergence takes longer. |
| **Client body buffering for retries** | `ResilientClient.Do` reads `req.Body` into memory when `req.GetBody == nil` so retries can replay the payload. | Enables transparent retry of non-streaming `POST`/`PUT` requests; large streaming uploads should supply `GetBody` or bypass automatic retries to bound memory use. |
| **Trusting `X-Request-Priority` / `X-Idempotent` headers** | `proxy.PriorityFromRequest` and `isIdempotent` read HTTP headers to classify priority and hedge eligibility. | Simple, explicit contract for internal service meshes; untrusted external traffic must strip or overwrite these headers at the edge gateway. |
| **Mutex-guarded ring buffer & queues** | `Gradient2`, `CoDelShedder`, and `Budget` synchronize state under short-lived per-instance mutexes. | Keeps invariants exact and race-free with minimal allocations; under extreme single-instance core counts (64+ cores), sharded counters could reduce contention further. |
| **Non-cancelling downstream work in simulator** | `sim.downstreamModel` intentionally holds backend worker slots for full service time once admitted. | Accurately reproduces non-instantaneous DB/RPC cancellation that causes real-world metastable lock-in when clients retry blindly. |
