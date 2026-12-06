# Slipstream

A real-time stream processor for vehicle fleet telemetry, in Go. Vehicles report position,
speed, fuel, engine temperature and fault codes once a second. Slipstream:
- computes 1-minute and 5-minute windowed aggregates per vehicle in **event time**
- detects anomalies
- serves current state over gRPC and HTTP
- makes history searchable

It stays correct when consumers restart mid-window and when readings arrive late, out of
order or twice.

No Kafka Streams, Flink or Benthos: the windowing, watermarks and state handling are the
project. `franz-go` is used as a Kafka client only.

```
generator ──► Redpanda/Kafka ──► processor (one goroutine per partition, bounded queues)
              telemetry topic      │  decode → validate → dedupe → panes/watermark → anomaly
                                   ├─► Postgres   rollups + checkpoint, ONE transaction
                                   ├─► Redis      hot state per vehicle (newer-only)
                                   ├─► OpenSearch history (deterministic ids)
                                   └─► Kafka      alerts, telemetry.late, telemetry.rejected
api ──► gRPC (reflection) + HTTP/JSON: GetVehicleState · QueryHistory · StreamAlerts
```

## Invariants and their tests

| | Invariant | Proven by |
|---|---|---|
| I1 | At-least-once input, **exactly-once aggregates** | SIGKILL + restart + rebalance on real Redpanda: 1,384 windows identical to an uninterrupted run (`internal/integration`) |
| I2 | Late events are handled, never silently dropped | `TestLatenessBoundary`; late readings go to `telemetry.late` and are counted |
| I3 | Backpressure, not OOM | 532k-record backlog: heap +37 MB, flat (`TestBackpressureKeepsMemoryFlat`) |
| I4 | Per-device order, no global-order assumption | keyed partitioning; one engine per partition |
| I5 | Graceful shutdown | SIGTERM drains partitions and checkpoints; a deadline force-exits, and replay recovers |

## Measured

On a 4-vCPU GitHub runner shared by every component. Details in [docs/BENCHMARK.md](docs/BENCHMARK.md).

| | |
|---|---|
| Sustained ingest, history indexing off | **50,059 readings/s**, end-to-end p50 38 ms, p95 59 ms, p99 145 ms, 221 MB RSS |
| Same with OpenSearch indexing on | 43,127/s; OpenSearch is the bottleneck, and the backlog waits in Kafka |
| Anomaly detection (1.43M readings) | precision ≥ 0.966 and recall ≥ 0.937 on every alert type |

## Run it

```bash
make up                         # Redpanda, Postgres, Redis, OpenSearch, Prometheus, Grafana
make run-processor & make run-api &
make run-generator              # 500 vehicles in real time
curl localhost:8080/v1/vehicles/veh-00001/state
grpcurl -plaintext localhost:9090 list
open http://localhost:3000      # Grafana dashboard, provisioned from deploy/grafana
make test                       # unit tests + the Postgres crash-restart test
make test-integration           # adds the real-Kafka tests
```

## Read next

[docs/WALKTHROUGH.md](docs/WALKTHROUGH.md) · [docs/INTERVIEW.md](docs/INTERVIEW.md) · [docs/BENCHMARK.md](docs/BENCHMARK.md)
