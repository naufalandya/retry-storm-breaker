# Security Policy

## Supported Versions

Security fixes are maintained on the latest `main` branch targeting Go 1.25+.

| Version | Supported |
|---|---|
| `main` (latest) | Yes |
| Older snapshots | No |

## Threat Model Scope

`retry-storm-breaker` provides adaptive concurrency limiting, priority load shedding, retry budgeting, hedged requests, and an HTTP reverse proxy (`serve`).

### Deployment Security Considerations

- **Priority & Idempotency Header Spoofing**: `proxy.ResilientHandler` trusts `X-Request-Priority` (`critical`, `normal`, `best_effort`) and `proxy.ResilientClient` honors `X-Idempotent: true`. If deployed at an untrusted edge, strip or overwrite these headers at an authenticated gateway so external clients cannot elevate traffic to `CRITICAL` or trigger hedged duplicate mutations.
- **Request Body Buffering**: When `req.GetBody` is nil, `ResilientClient.Do` buffers the request body to allow safe retry replays. Enforce upstream request size limits (e.g., `http.MaxBytesReader`) before the proxy to prevent memory exhaustion from oversized payloads.
- **Unauthenticated Telemetry Endpoints**: `proxy.ReverseProxy` exposes `/metrics` and `/healthz` on the listening address. Bind the proxy behind an internal network boundary or wrap it with authentication/authorization middleware before exposing it outside a private network.
- **TLS Termination**: The `serve` subcommand uses plain HTTP (`srv.ListenAndServe`). Terminate TLS at a load balancer/sidecar or wrap the handler in a TLS-configured `http.Server` in production.

## Reporting a Vulnerability

If you discover a security vulnerability (such as request smuggling, memory/goroutine leaks under malicious input, or header-handling flaws):

1. **Do not** open a public issue with exploit details before a fix is coordinated.
2. Report it via GitHub Security Advisories (private vulnerability reporting) on this repository, or contact the repository maintainer privately with:
   - Affected package/component and version.
   - Minimal reproduction steps or Go test case.
   - Expected vs. observed security impact.
3. You can expect an initial acknowledgment within 72 hours and a coordinated resolution timeline once verified.
