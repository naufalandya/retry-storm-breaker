# retry-storm-breaker

Zero-dependency Go 1.25 metastable retry-storm defense combining a Netflix Gradient2 adaptive concurrency limiter, CoDel priority load shedder, Google SRE sliding-window retry budget, and Tail-At-Scale hedged requests.

## The Problem: Metastable Retry Storms

In distributed services, transient slowdowns (a brief GC pause, database primary failover, or cache miss storm) routinely escalate into prolonged outages that **persist long after the original fault is gone**. This phenomenon — documented in AWS, Google SRE, Netflix, and Stripe postmortems and formalized as *metastable failures* — follows a predictable feedback loop:

1. **Trigger**: Downstream capacity dips briefly, pushing in-flight requests past the worker/connection-pool saturation point.
2. **Queueing & Timeouts**: Little's Law queueing delay spikes past client RPC timeouts.
3. **Retry Amplification**: Clients with static concurrency pools and blind `3x` retries immediately replay every failed/timed-out request, multiplying offered load by `3x–4x`.
4. **Metastable Lock-In**: Even after the downstream fault heals, the sustained wave of blind retries and backlog holds in-flight concurrency above saturation, keeping latency above timeouts and preventing automatic recovery without manual intervention.

`retry-storm-breaker` eliminates this feedback loop at both ingress and egress using closed-loop control theory with **zero third-party dependencies** (Go 1.25 standard library only).

## Control Loop Architecture

```mermaid
flowchart LR
    Client["Client Traffic (CRITICAL / NORMAL / BEST_EFFORT)"] --> RC["ResilientClient (Egress)"]
    subgraph Egress["Egress Controls (internal/retry)"]
        RC --> RB["SRE Sliding-Window Retry Budget (<= 10% cap + Full Jitter Backoff)"]
        RC --> HG["Tail-At-Scale Hedge Controller (p95 threshold, <= 5% cap, cancel loser ctx)"]
    end

    RB --> RH["ResilientHandler (Ingress)"]
    HG --> RH

    subgraph Ingress["Ingress Controls (internal/limiter)"]
        RH --> CD["CoDel Priority Load Shedder (CRITICAL > NORMAL > BEST_EFFORT)"]
        CD -->|"503 + X-Shed-Reason"| Shed["Fast Edge Shed (< 2ms)"]
        CD --> G2["Gradient2 Adaptive Concurrency Limiter (longRTT / shortRTT)"]
    end

    G2 --> Upstream["Downstream Service"]
    Upstream -->|"RTT & Status Feedback"| G2
    RH -.-> Metrics["/metrics JSON Telemetry"]
```

### Core Mechanisms

- **Netflix Gradient2 Adaptive Concurrency Limiter (`internal/limiter/gradient2.go`)**: Tracks a fast short-window RTT EWMA against a slow baseline RTT EWMA (`gradient = clamp(tolerance * longRTT / shortRTT, 0.5, 1.0)`) and adjusts the in-flight concurrency limit using Little's Law (`newLimit = limit * gradient + sqrt(limit)`), shrinking under queueing inflation and ramping cleanly on recovery without static thread-pool constants.
- **CoDel Priority Load Shedder (`internal/limiter/codel.go`)**: Pairs priority-stratified queueing (`CRITICAL` > `NORMAL` > `BEST_EFFORT` via `X-Request-Priority`) with Jacobson/Nichols Controlled Delay (CoDel) sojourn monitoring and priority preemption, dropping stale `BEST_EFFORT` work at the edge before it consumes downstream CPU.
- **Google SRE Adaptive Retry Budget & Full Jitter (`internal/retry/budget.go`)**: Enforces a hard sliding-window retry ratio cap (default `<= 10%` of normal request volume) paired with AWS-style Full Jitter exponential backoff (`rand(0, min(cap, base * 2^attempt))`), making retry amplification storms mathematically impossible.
- **Tail-At-Scale Hedged Request Controller (`internal/retry/hedge.go`)**: Tracks live empirical `p95` latency and dispatches a secondary hedged call only when the primary exceeds `p95` and the strict `<= 5%` hedge budget allows, immediately cancelling the slower in-flight `context.Context` the instant a winner returns.
- **HTTP Middleware & Reverse Proxy (`internal/proxy/resilient.go`)**: Drop-in `ResilientHandler`, `ResilientClient`, and `ReverseProxy` exposing live JSON telemetry at `/metrics`.

## Measured Metastable Outage Comparison

Measured via `retry-storm-breaker simulate` against a real `httptest` HTTP downstream (`220 req/s`, `20% CRITICAL` / `40% NORMAL` / `40% BEST_EFFORT`, `1.0s` steady state → `1.5s` capacity brownout → `2.5s` recovery window). Full machine-readable output is saved in [reports/retry_storm_simulation.md](reports/retry_storm_simulation.md) and [reports/retry_storm_simulation.json](reports/retry_storm_simulation.json).

| Metric | `naive_static_retries` | `adaptive_protected` |
| :--- | :---: | :---: |
| Goodput (req/s) | 46.40 | **177.40** |
| Overall Success Rate | 21.09% | **80.64%** |
| **CRITICAL Success Rate** | 19.91% (46/231) | **100.00% (231/231)** |
| Retry Amplification Ratio | 3.37x (236.73% retries) | **1.03x (2.64% retries)** |
| Peak Downstream In-Flight | 154 | **8** |
| End-to-End p50 / p95 / p99 Latency | 487.4 / 497.3 / 506.2 ms | **6.4 / 110.3 / 230.7 ms** |
| CRITICAL p99 Latency | 505.6 ms | **109.8 ms** |
| Recovery Window Success Rate | 0.00% | **100.00%** |
| **Recovery Time After Brownout Ends** | >2500 ms (metastable stall) | **0 ms** |

### Tail-At-Scale Hedged Requests (`hedged_tail_demo`)

Measured across `400` real HTTP requests against a downstream with `5.0%` straggler nodes (`150 ms` vs `4 ms` fast path):

| Metric | Baseline (No Hedging) | Bounded p95 Hedging (<= 5% Budget) |
| :--- | :---: | :---: |
| p50 Latency | 4.54 ms | 4.35 ms |
| p95 Latency | 6.92 ms | 10.59 ms |
| **p99 Latency** | 150.51 ms | **20.09 ms (86.7% reduction)** |
| Extra Request Load | 0.00% | **4.75%** (19 hedges fired, 18 wins) |
| Loser Contexts Cancelled | 0 | **19** |

## Repository Layout

```text
.
├── cmd/retry-storm-breaker/main.go   # CLI: simulate, serve, version
├── internal/
│   ├── limiter/                      # Gradient2 adaptive limiter & CoDel priority shedder
│   ├── retry/                        # SRE sliding-window retry budget, Full Jitter, Hedged requests
│   ├── proxy/                        # HTTP ResilientHandler, ResilientClient, ReverseProxy & /metrics
│   └── sim/                          # Live httptest metastable chaos simulator & report generator
└── reports/                          # Generated Markdown & JSON chaos simulation reports
```

## Quickstart

Requires **Go 1.25+** (no external dependencies).

```bash
# Run static checks, race-detector test suite, and build
go vet ./...
go test -v -race -count=1 ./...
go build -o retry-storm-breaker ./cmd/retry-storm-breaker

# Run the live HTTP metastable outage & hedged tail-latency chaos simulator
./retry-storm-breaker simulate --out-dir reports

# Run the live HTTP resilience reverse proxy with /metrics telemetry
./retry-storm-breaker serve --listen :8080 --upstream http://127.0.0.1:9000 --retry-ratio 0.10 --codel-target 15ms

# Run microbenchmarks
go test -run='^$' -bench=. -benchmem ./...
```

## Documentation

- [Architecture](docs/ARCHITECTURE.md) — package layer boundaries (verified via AST boundary tests), control loop flow, invariants, and design trade-offs.
- [Security Policy](SECURITY.md) — supported versions, deployment threat model, and vulnerability reporting.

## License

MIT License. See [LICENSE](LICENSE).
