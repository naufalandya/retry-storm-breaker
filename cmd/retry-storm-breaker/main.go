package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/naufalandya/retry-storm-breaker/internal/limiter"
	"github.com/naufalandya/retry-storm-breaker/internal/proxy"
	"github.com/naufalandya/retry-storm-breaker/internal/retry"
	"github.com/naufalandya/retry-storm-breaker/internal/sim"
)

const version = "1.0.0"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "simulate":
		runSimulate(os.Args[2:])
	case "serve":
		runServe(os.Args[2:])
	case "version":
		fmt.Printf("retry-storm-breaker v%s (%s %s/%s)\n", version, runtime.Version(), runtime.GOOS, runtime.GOARCH)
	case "-h", "--help", "help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`retry-storm-breaker — Metastable Retry-Storm Defense (Gradient2 + CoDel + SRE Retry Budget + Hedged Requests)

Usage:
  retry-storm-breaker <command> [flags]

Commands:
  simulate    Run live HTTP metastable outage & tail-latency chaos simulations and write reports
  serve       Start the adaptive resilience HTTP reverse proxy with /metrics JSON telemetry
  version     Print version and Go runtime information`)
}

func runSimulate(args []string) {
	fs := flag.NewFlagSet("simulate", flag.ExitOnError)
	outDir := fs.String("out-dir", "reports", "Directory where markdown and JSON reports are written")
	seed := fs.Uint64("seed", 42, "Deterministic PRNG seed for workload priority mix")
	rate := fs.Int("rate", 220, "Logical request arrival rate per second")
	printJSON := fs.Bool("json", false, "Print full simulation JSON to stdout")
	_ = fs.Parse(args)

	cfg := sim.DefaultSimConfig()
	cfg.Seed = *seed
	if *rate > 0 {
		cfg.ArrivalRatePerSec = *rate
	}

	fmt.Println("Running live HTTP metastable retry-storm chaos simulation...")
	report := sim.RunSuite(cfg)

	mdPath, jsonPath, err := sim.WriteReports(report, *outDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to write reports: %v\n", err)
		os.Exit(1)
	}

	if *printJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		fmt.Println()
		fmt.Print(sim.RenderMarkdown(report))
	}

	fmt.Printf("\nReports written:\n  - %s\n  - %s\n", mdPath, jsonPath)
}

func runServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := fs.String("listen", ":8080", "Address to listen on")
	upstreamRaw := fs.String("upstream", "", "Upstream HTTP target URL (e.g. http://127.0.0.1:9000)")
	minLimit := fs.Int("min-limit", 4, "Gradient2 minimum concurrency limit")
	maxLimit := fs.Int("max-limit", 200, "Gradient2 maximum concurrency limit")
	initialLimit := fs.Int("initial-limit", 24, "Gradient2 initial concurrency limit")
	retryRatio := fs.Float64("retry-ratio", 0.10, "SRE retry budget maximum retry ratio")
	codelTarget := fs.Duration("codel-target", 15*time.Millisecond, "CoDel target queue sojourn delay")
	enableHedging := fs.Bool("hedge", false, "Enable Tail-At-Scale hedged requests for idempotent GETs")
	_ = fs.Parse(args)

	if *upstreamRaw == "" {
		fmt.Fprintln(os.Stderr, "error: --upstream is required (e.g. --upstream http://127.0.0.1:9000)")
		os.Exit(1)
	}
	target, err := url.Parse(*upstreamRaw)
	if err != nil || target.Scheme == "" || target.Host == "" {
		fmt.Fprintf(os.Stderr, "error: invalid --upstream URL %q\n", *upstreamRaw)
		os.Exit(1)
	}

	rp := proxy.NewReverseProxy(proxy.ProxyConfig{
		Upstream: target,
		Handler: proxy.HandlerConfig{
			Gradient2: limiter.Gradient2Config{
				InitialLimit: *initialLimit,
				MinLimit:     *minLimit,
				MaxLimit:     *maxLimit,
			},
			CoDel: limiter.CoDelConfig{
				TargetDelay: *codelTarget,
			},
		},
		Client: proxy.ClientConfig{
			MaxAttempts:   3,
			EnableHedging: *enableHedging,
			Budget: retry.BudgetConfig{
				MaxRetryRatio: *retryRatio,
			},
		},
	})

	srv := &http.Server{
		Addr:              *listen,
		Handler:           rp,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		fmt.Printf("retry-storm-breaker proxy listening on %s -> %s (metrics at /metrics)\n", *listen, target.String())
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			fmt.Fprintf(os.Stderr, "server error: %v\n", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}
}
