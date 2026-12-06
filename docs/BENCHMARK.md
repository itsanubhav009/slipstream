# Benchmarks

Measured numbers only, each with the command that reproduces it. Raw output is committed
in `docs/benchmarks/`.

## 1. Throughput and end-to-end latency at 50,000 readings/s

**Where:** a GitHub Actions `ubuntu-latest` runner (4 vCPU, 15 GB RAM). The broker,
Postgres, Redis, OpenSearch, the processor and the load generator **all shared those 4
vCPUs**. **How:** run the `loadtest` workflow (Actions → loadtest → Run workflow, rate
50000, 60 s), or locally:

```bash
make up && docker compose exec redpanda rpk topic create telemetry -p 8
HISTORY=off go run ./cmd/processor &      # or HISTORY=on
go run ./cmd/loadtest -rate 50000 -seconds 60 -vehicles 5000
```

Each record carries a `sent-at-ns` header. End-to-end latency runs from produce until the
batch containing that record has been written to every sink (hot state, history, alerts,
side outputs, and the checkpoint when one is due). Percentiles are interpolated inside
histogram buckets, so p99 is only as precise as the bucket around it.

| | History sink **off** | History sink **on** (OpenSearch) |
|---|---|---|
| Produced | 3,012,304 at 50,278/s | 3,012,304 at 50,274/s |
| Processed, overall | **50,059/s** (kept up) | 43,127/s (fell behind) |
| Backlog left when producing stopped | drained 0.3 s later | drained 9.9 s later; peak lag 228,076 records |
| End-to-end p50 / p95 / p99 | **38 / 59 / 145 ms** | 4,667 / 12,777 / 14,555 ms |
| Processor peak RSS / heap | 221 MB / 161 MB | 341 MB / 282 MB |

**Reading it honestly.** On this machine the processor sustains 50k/s with sub-150 ms p99
when it isn't indexing every reading into OpenSearch. Single-node OpenSearch on the same
4 vCPUs (1 GB heap) can't index 50k documents per second, so with history on, the
pipeline falls behind and latency becomes queueing time. This is the backpressure design
doing its job: the backlog waits in Kafka, while memory stays bounded (341 MB at peak with
228k records behind). The fix is capacity, not code: OpenSearch on its own nodes, larger
bulk requests, or indexing a downsampled history.

## 2. Backpressure: a 10x spike grows lag, not memory (I3)

`go test -race -run TestBackpressureKeepsMemoryFlat -v ./internal/integration/`
(needs the stack: `make test-integration`). From the CI run of commit
`test: slow the backpressure sink`:

| Input before the consumer starts | 602,416 records (37 MB encoded) |
|---|---|
| Consumer lag: peak / after 12 s | 532,416 / 393,257 |
| Heap growth over baseline | 37 MB |
| Peak heap, first half / second half of the run | 39 MB / 40 MB |

## 3. Crash correctness (I1): asserted, not timed

| Test | Result |
|---|---|
| `internal/window`: `TestCrashAndReplayFromCheckpointMatchesUninterruptedRun` | 40 random crash points, every window identical |
| `internal/sink`: `TestCrashRestartGivesIdenticalRollups` (real Postgres) | 3 trials × 4 crashes: 776 windows identical, 23,851 history documents |
| `internal/integration`: `TestKillRestartAndRebalanceAgainstRealKafka` (real Redpanda) | SIGKILL + restart + a second processor joining mid-stream: 1,384 windows identical to an uninterrupted run; history count, hot state and late output checked |

## 4. Anomaly detection quality

`go test -run TestDetectorQuality -v ./internal/anomaly/`: 200 vehicles × 2 hours of
generated data (seed 2026), 1,432,820 readings, scored against the generator's ground truth.
An alert matches an injected anomaly with the same device and type within 1.5 s.

| Type | Injected | Alerts | True pos. | False pos. | Precision | Recall |
|---|---|---|---|---|---|---|
| Speed glitch | 410 | 391 | 391 | 0 | 1.000 | 0.954 |
| Engine temperature | 416 | 414 | 413 | 1 | 0.998 | 0.993 |
| Harsh braking | 301 | 292 | 282 | 10 | 0.966 | 0.937 |
| Geofence exit | 209 | 209 | 209 | 0 | 1.000 | 1.000 |

The thresholds (`anomaly.DefaultConfig`) were tuned on this same generator, so these
numbers are **in-distribution** and optimistic. Real telemetry has failure modes the
generator doesn't model. The first version, a z-score on raw speed, measured 160,866
false positives for 410 injections; that measurement is why speed is scored on
acceleration.

## Not measured

- Multi-node anything: one broker, one database, one search node.
- Behaviour on real vehicle data.
- Latency of the gRPC API under load.
