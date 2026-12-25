# Metastable Retry-Storm Chaos Simulation Report

- **Generated At**: `2026-12-25T20:35:42Z`
- **Workload**: `220 req/s` mixed priority (`20% CRITICAL`, `40% NORMAL`, `40% BEST_EFFORT`)
- **Fault Profile**: `1.0s` steady state -> `1.5s` downstream capacity brownout -> `2.5s` recovery window (real `httptest` HTTP traffic)

## 1. Metastable Outage Comparison: Naive Static Retries vs. Adaptive Protected

| Metric | `naive_static_retries` | `adaptive_protected` |
| :--- | :---: | :---: |
| Goodput (req/s) | 46.40 | **177.40** |
| Overall Success Rate | 21.09% | **80.64%** |
| **CRITICAL Success Rate** | 19.91% (46/231) | **100.00% (231/231)** |
| NORMAL Success Rate | 22.00% | 82.40% |
| BEST_EFFORT Success Rate | 20.87% | 69.35% (shed cleanly at edge: 148) |
| Retry Amplification Ratio | 3.37x (236.73% retries) | **1.03x (2.64% retries)** |
| Peak Downstream In-Flight | 154 | **8** |
| End-to-End Latency p50 / p95 / p99 | 487.4 / 497.3 / 506.2 ms | **6.4 / 110.3 / 230.7 ms** |
| CRITICAL Latency p99 | 505.6 ms | **109.8 ms** |
| Recovery Window Success Rate | 0.00% | **100.00%** |
| **Time to Recover After Brownout Ends** | >2500 ms (metastable stall) | **0 ms** |

## 2. Phase-by-Phase Breakdown

| Phase | Naive Success % | Naive CRITICAL % | Naive p99 (ms) | Protected Success % | Protected CRITICAL % | Protected p99 (ms) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `steady_state` | 100.00% | 100.00% | 7.5 | 100.00% | **100.00%** | **7.2** |
| `brownout_1.5s` | 3.64% | 4.29% | 489.3 | 35.45% | **100.00%** | **335.6** |
| `recovery_window` | 0.00% | 0.00% | 512.0 | 100.00% | **100.00%** | **15.3** |

## 3. Tail-At-Scale Hedged Requests (`hedged_tail_demo`)

Workload: `400` real HTTP requests against a downstream with `5.0%` straggler nodes (`150ms` vs `4ms` fast path).

| Metric | Baseline (No Hedging) | Bounded p95 Hedging (<= 5% Budget) |
| :--- | :---: | :---: |
| p50 Latency | 4.54 ms | 4.35 ms |
| p95 Latency | 6.92 ms | 10.59 ms |
| **p99 Latency** | 150.51 ms | **20.09 ms (86.7% reduction)** |
| Extra Request Load | 0.00% | **4.75%** (`19` hedges fired, `18` hedge wins) |
| Loser Contexts Cancelled Immediately | 0 | **19** |
