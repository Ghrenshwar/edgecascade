# EdgeCascade — distributed multi-tier CDN lab

A systems engineering project in Go that demonstrates how a tiered CDN can reduce origin load, handle cache stampedes, and tolerate failed upstreams. The public experiment runner is bounded and safe: it serves synthetic data and does not proxy arbitrary user-supplied URLs.

## Architecture

Client → consistent-hash router → 3 edge cache nodes → 2 shield cache nodes → 2 origins. Prometheus scrapes metrics and Grafana visualizes them.

The separate Docker Compose topology defines ten services. Run this locally with Docker Compose; the Vercel-hosted demonstration runs the same Go cache, deduplication, routing and breaker algorithms in a fresh **in-process logical** topology for each experiment. It is not a deployed geo-distributed CDN and has no persistent shared Vercel cache.

Core implementation:
- Bounded TTL cache with an LRU admission window, count-min frequency sketch and a frequency-admitted main LRU segment. This is a **simplified W-TinyLFU-inspired policy**, not a full production W-TinyLFU implementation (the main segment is not SLRU).
- Per-key concurrent misses share one fetch and wait for its completion. A bounded upstream context separates follower requests from the leader's disconnect.
- Virtual-node consistent hashing (64 points/backend), fallback order, and a circuit breaker that opens after 3 failures for 2 seconds, then allows one probe.
- Tag-based per-node invalidation and a generation guard to prevent an in-flight result from repopulating a purged cache. Distributed Compose operators must fan out authenticated purge requests to each cache node; the demo does so directly.
- Prometheus counters for hits, misses, coalesced requests, fetches, failures and failover attempts; Grafana datasource configured in Compose.

## Live experiments

Each experiment invokes the real Go implementation; metrics are measured, not predetermined:

- burst: 500 concurrent synthetic requests for one cold object.
- cache: compare cache hits for the same deterministic hot-set/scan trace with both policies.
- failover: inject a failed primary and observe backup traffic.
- purge: warm a key, invalidate its tag across all caches, then request it again.

Observed on 2026-12-25 at the hosted demo (HTTP 200 for all scenarios): burst 500 requests → 499 coalesced → one origin fetch; cache 3,192/5,760 hits (55.42%) versus LRU 2,880/5,760 (50.00%), a gain of 5.42 percentage points on the stated workload; backup handled five out of five outage requests; tag invalidation removed two cached copies and triggered a fresh origin fetch. These are reproducible synthetic results, not production-traffic claims.

Live demo: https://edgecascade.vercel.app/

Start locally: go run .

Example: curl 'http://localhost:8080/api/run?scenario=burst'

The public dashboard lets you run all four workloads. P95 latency is measured within a workload, not across Internet clients. Cache policy hit rates depend on the synthetic workload; do not generalize them to production traffic.

## Docker Compose

Start: docker compose up --build

Try two requests: curl -i http://localhost:8080/content/catalog/hero

Inspect a node: docker compose exec edge1 wget -qO- http://localhost:8080/metrics

Router localhost:8080, Prometheus localhost:9090, Grafana localhost:3000. Prometheus query: sum(rate(edgecascade_hits_total[1m])) and sum(rate(edgecascade_requests_total[1m])). Supply GRAFANA_PASSWORD and a strong ADMIN_TOKEN in your local shell for operator use; node APIs are not published to the host by Compose. Node endpoint POST /admin/purge?tag=catalog requires a configured bearer token.

In a real distributed deployment add authenticated service discovery, persistent cache metadata, global invalidation propagation, TLS, quotas, request tracing, and production-grade load testing. The experiments and topology are an educational implementation, not a security-hardened proxy or production CDN.

## Verification

Run go test -race ./..., go vet ./..., go test -bench . ./internal/cdn, go build ./..., and docker compose config.

The test suite covers cold-request coalescing, bounded capacity, expiry, tag invalidation, stale fill prevention, deterministic hashing, breaker fallback, and the four experiment flows.
