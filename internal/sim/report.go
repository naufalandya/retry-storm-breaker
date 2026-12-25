package sim

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// WriteReports writes both the Markdown and JSON chaos simulation reports into outDir.
func WriteReports(report SuiteReport, outDir string) (mdPath, jsonPath string, err error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return "", "", fmt.Errorf("create output directory: %w", err)
	}

	jsonPath = filepath.Join(outDir, "retry_storm_simulation.json")
	jsonBytes, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return "", "", fmt.Errorf("marshal report json: %w", err)
	}
	if err := os.WriteFile(jsonPath, append(jsonBytes, '\n'), 0o644); err != nil {
		return "", "", fmt.Errorf("write json report: %w", err)
	}

	mdPath = filepath.Join(outDir, "retry_storm_simulation.md")
	mdContent := RenderMarkdown(report)
	if err := os.WriteFile(mdPath, []byte(mdContent), 0o644); err != nil {
		return "", "", fmt.Errorf("write markdown report: %w", err)
	}

	return mdPath, jsonPath, nil
}

// RenderMarkdown formats the SuiteReport as a GitHub-flavored Markdown report.
func RenderMarkdown(r SuiteReport) string {
	var b strings.Builder

	naive := r.NaiveMode
	prot := r.ProtectedMode
	hedge := r.HedgedTailDemo

	formatRecovery := func(m ModeResult) string {
		if m.Recovered {
			return fmt.Sprintf("%.0f ms", m.RecoveryTimeMs)
		}
		return fmt.Sprintf(">%.0f ms (metastable stall)", m.RecoveryTimeMs)
	}

	b.WriteString("# Metastable Retry-Storm Chaos Simulation Report\n\n")
	fmt.Fprintf(&b, "- **Generated At**: `%s`\n", r.GeneratedAt.Format("2006-01-02T15:04:05Z"))
	fmt.Fprintf(&b, "- **Workload**: `%d req/s` mixed priority (`20%% CRITICAL`, `40%% NORMAL`, `40%% BEST_EFFORT`)\n", r.Config.ArrivalRatePerSec)
	fmt.Fprintf(&b, "- **Fault Profile**: `%.1fs` steady state -> `%.1fs` downstream capacity brownout -> `%.1fs` recovery window (real `httptest` HTTP traffic)\n\n",
		r.Config.SteadyDuration.Seconds(), r.Config.BrownoutDuration.Seconds(), r.Config.RecoveryDuration.Seconds())

	b.WriteString("## 1. Metastable Outage Comparison: Naive Static Retries vs. Adaptive Protected\n\n")
	b.WriteString("| Metric | `naive_static_retries` | `adaptive_protected` |\n")
	b.WriteString("| :--- | :---: | :---: |\n")
	fmt.Fprintf(&b, "| Goodput (req/s) | %.2f | **%.2f** |\n", naive.GoodputReqPerSec, prot.GoodputReqPerSec)
	fmt.Fprintf(&b, "| Overall Success Rate | %.2f%% | **%.2f%%** |\n", naive.OverallSuccessPct, prot.OverallSuccessPct)
	fmt.Fprintf(&b, "| **CRITICAL Success Rate** | %.2f%% (%d/%d) | **%.2f%% (%d/%d)** |\n",
		naive.CriticalSuccessPct, naive.CriticalSuccess, naive.CriticalTotal,
		prot.CriticalSuccessPct, prot.CriticalSuccess, prot.CriticalTotal)
	fmt.Fprintf(&b, "| NORMAL Success Rate | %.2f%% | %.2f%% |\n", naive.NormalSuccessPct, prot.NormalSuccessPct)
	fmt.Fprintf(&b, "| BEST_EFFORT Success Rate | %.2f%% | %.2f%% (shed cleanly at edge: %d) |\n",
		naive.BestEffortSuccessPct, prot.BestEffortSuccessPct, prot.ShedAtEdgeCount)
	fmt.Fprintf(&b, "| Retry Amplification Ratio | %.2fx (%.2f%% retries) | **%.2fx (%.2f%% retries)** |\n",
		naive.RetryAmplification, naive.RetryRatePct, prot.RetryAmplification, prot.RetryRatePct)
	fmt.Fprintf(&b, "| Peak Downstream In-Flight | %d | **%d** |\n", naive.PeakDownstreamInFlight, prot.PeakDownstreamInFlight)
	fmt.Fprintf(&b, "| End-to-End Latency p50 / p95 / p99 | %.1f / %.1f / %.1f ms | **%.1f / %.1f / %.1f ms** |\n",
		naive.LatencyP50Ms, naive.LatencyP95Ms, naive.LatencyP99Ms,
		prot.LatencyP50Ms, prot.LatencyP95Ms, prot.LatencyP99Ms)
	fmt.Fprintf(&b, "| CRITICAL Latency p99 | %.1f ms | **%.1f ms** |\n", naive.CriticalP99Ms, prot.CriticalP99Ms)
	fmt.Fprintf(&b, "| Recovery Window Success Rate | %.2f%% | **%.2f%%** |\n", naive.RecoveryWindowSuccess, prot.RecoveryWindowSuccess)
	fmt.Fprintf(&b, "| **Time to Recover After Brownout Ends** | %s | **%s** |\n\n",
		formatRecovery(naive), formatRecovery(prot))

	b.WriteString("## 2. Phase-by-Phase Breakdown\n\n")
	b.WriteString("| Phase | Naive Success % | Naive CRITICAL % | Naive p99 (ms) | Protected Success % | Protected CRITICAL % | Protected p99 (ms) |\n")
	b.WriteString("| :--- | :---: | :---: | :---: | :---: | :---: | :---: |\n")
	for i := 0; i < len(naive.PhaseBreakdown) && i < len(prot.PhaseBreakdown); i++ {
		np := naive.PhaseBreakdown[i]
		pp := prot.PhaseBreakdown[i]
		fmt.Fprintf(&b, "| `%s` | %.2f%% | %.2f%% | %.1f | %.2f%% | **%.2f%%** | **%.1f** |\n",
			np.Phase, np.SuccessPct, np.CriticalSuccessPct, np.P99Ms,
			pp.SuccessPct, pp.CriticalSuccessPct, pp.P99Ms)
	}
	b.WriteString("\n")

	b.WriteString("## 3. Tail-At-Scale Hedged Requests (`hedged_tail_demo`)\n\n")
	fmt.Fprintf(&b, "Workload: `%d` real HTTP requests against a downstream with `%.1f%%` straggler nodes (`150ms` vs `4ms` fast path).\n\n",
		hedge.Requests, hedge.StragglerRatePct)
	b.WriteString("| Metric | Baseline (No Hedging) | Bounded p95 Hedging (<= 5% Budget) |\n")
	b.WriteString("| :--- | :---: | :---: |\n")
	fmt.Fprintf(&b, "| p50 Latency | %.2f ms | %.2f ms |\n", hedge.BaselineP50Ms, hedge.HedgedP50Ms)
	fmt.Fprintf(&b, "| p95 Latency | %.2f ms | %.2f ms |\n", hedge.BaselineP95Ms, hedge.HedgedP95Ms)
	fmt.Fprintf(&b, "| **p99 Latency** | %.2f ms | **%.2f ms (%.1f%% reduction)** |\n",
		hedge.BaselineP99Ms, hedge.HedgedP99Ms, hedge.P99ReductionPct)
	fmt.Fprintf(&b, "| Extra Request Load | 0.00%% | **%.2f%%** (`%d` hedges fired, `%d` hedge wins) |\n",
		hedge.ExtraLoadPct, hedge.HedgesFired, hedge.HedgeWins)
	fmt.Fprintf(&b, "| Loser Contexts Cancelled Immediately | 0 | **%d** |\n", hedge.LosersCancelled)

	return b.String()
}
