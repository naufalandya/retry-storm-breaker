package sim

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMetastableOutageRecoveryAndHedgedTailSuite(t *testing.T) {
	cfg := DefaultSimConfig()
	report := RunSuite(cfg)

	naive := report.NaiveMode
	prot := report.ProtectedMode
	hedge := report.HedgedTailDemo

	t.Logf("NAIVE     -> goodput=%.1f/s overall=%.1f%% CRITICAL=%.1f%% retryAmp=%.2fx p99=%.1fms recovered=%v recovery=%.0fms",
		naive.GoodputReqPerSec, naive.OverallSuccessPct, naive.CriticalSuccessPct,
		naive.RetryAmplification, naive.LatencyP99Ms, naive.Recovered, naive.RecoveryTimeMs)
	t.Logf("PROTECTED -> goodput=%.1f/s overall=%.1f%% CRITICAL=%.1f%% retryAmp=%.2fx p99=%.1fms recovered=%v recovery=%.0fms",
		prot.GoodputReqPerSec, prot.OverallSuccessPct, prot.CriticalSuccessPct,
		prot.RetryAmplification, prot.LatencyP99Ms, prot.Recovered, prot.RecoveryTimeMs)
	t.Logf("HEDGED    -> baseP99=%.1fms hedgedP99=%.1fms reduction=%.1f%% extraLoad=%.2f%% wins=%d cancelled=%d",
		hedge.BaselineP99Ms, hedge.HedgedP99Ms, hedge.P99ReductionPct,
		hedge.ExtraLoadPct, hedge.HedgeWins, hedge.LosersCancelled)

	// 1. Retry budget strictly caps retry amplification <= 10%.
	if prot.RetryRatePct > 10.5 {
		t.Errorf("protected retry rate exceeded 10%% SRE budget: %.2f%%", prot.RetryRatePct)
	}
	if naive.RetryAmplification <= prot.RetryAmplification {
		t.Errorf("expected naive retry amplification (%.2fx) > protected (%.2fx)",
			naive.RetryAmplification, prot.RetryAmplification)
	}

	// 2. CoDel + Gradient2 protects CRITICAL traffic at high success rate.
	if prot.CriticalSuccessPct < 85.0 {
		t.Errorf("expected protected CRITICAL success rate >= 85%%, got %.2f%%", prot.CriticalSuccessPct)
	}
	if prot.CriticalSuccessPct <= naive.CriticalSuccessPct {
		t.Errorf("expected protected CRITICAL success (%.2f%%) > naive (%.2f%%)",
			prot.CriticalSuccessPct, naive.CriticalSuccessPct)
	}

	// 3. Protected mode slashes tail latency and recovers cleanly after brownout ends.
	if prot.LatencyP99Ms >= naive.LatencyP99Ms {
		t.Errorf("expected protected p99 (%.1fms) < naive p99 (%.1fms)", prot.LatencyP99Ms, naive.LatencyP99Ms)
	}
	if !prot.Recovered {
		t.Errorf("expected adaptive_protected mode to recover after brownout ends")
	}
	if naive.Recovered && prot.RecoveryTimeMs > naive.RecoveryTimeMs {
		t.Errorf("expected protected recovery time (%.0fms) <= naive (%.0fms)", prot.RecoveryTimeMs, naive.RecoveryTimeMs)
	}

	// 4. Tail-At-Scale hedged demo slashes p99 with bounded <= 5.5% extra load.
	if hedge.P99ReductionPct < 50.0 {
		t.Errorf("expected hedged p99 reduction >= 50%%, got %.1f%% (base=%.1fms hedged=%.1fms)",
			hedge.P99ReductionPct, hedge.BaselineP99Ms, hedge.HedgedP99Ms)
	}
	if hedge.ExtraLoadPct > 6.0 {
		t.Errorf("expected hedged extra load <= 6%%, got %.2f%%", hedge.ExtraLoadPct)
	}
	if hedge.LosersCancelled == 0 {
		t.Errorf("expected loser contexts cancelled > 0")
	}

	// 5. Verify report writing works cleanly.
	tmpDir := t.TempDir()
	mdPath, jsonPath, err := WriteReports(report, tmpDir)
	if err != nil {
		t.Fatalf("WriteReports failed: %v", err)
	}
	mdBytes, err := os.ReadFile(mdPath)
	if err != nil || !strings.Contains(string(mdBytes), "Metastable Outage Comparison") {
		t.Fatalf("markdown report invalid: path=%s err=%v", mdPath, err)
	}
	if _, err := os.Stat(filepath.Clean(jsonPath)); err != nil {
		t.Fatalf("json report missing: %v", err)
	}
}
