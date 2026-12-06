# Slipstream walkthrough

About 30 minutes, top to bottom. Each phase covers four things: the problem, the code that
solves it, why it beat the two obvious alternatives, and what breaks without it.

The one idea under everything: **processing is a deterministic function of (checkpoint,
records after it).** If that holds, a crash costs time, not correctness. A restart
recomputes exactly what was lost, and anything recomputed that was already written is
either identical or rejected by the sink.

Go idioms are called out as they appear. Coming from TypeScript, watch for these:
- explicit error returns instead of exceptions
- goroutines owned by something that can stop them
- channels as both queues and signals

---

## P0: Scaffold

**Problem.** The guarantees involve Kafka rebalances, crashes and real databases, so in-memory
fakes would prove little.

**Code.** `docker-compose.yml` runs Redpanda (a Kafka-compatible broker in one binary),
Postgres 16, Redis, OpenSearch, Prometheus and Grafana. `.github/workflows/ci.yml` runs
`golangci-lint`, `buf lint`, and `go test -race` against the same services. GitHub
service containers can't take a start command, so Redpanda is started with `docker run`
in a step.

**Go idiom: `-race`.** It instruments every memory access and fails the test on an
unsynchronized concurrent read and write. It found a real race in this project's test
sink (P2).

**A CI lesson learned here.** `go test | tee log` reports *tee's* exit status, so a failing
test left the job green. `set -o pipefail` fixes it. That's how a passing pipeline hid a
failing backpressure test for one run.

---

## P1: The generator

**Problem.** Every later claim, such as "late events are handled" or "anomalies are
detected with precision X", needs input whose faults and anomalies are known.

**Code.** `internal/generator/generator.go`. `NewFleet` seeds one PCG random source, so a
seed reproduces the stream exactly. `Tick` simulates one second for every vehicle:
- speed is mean-reverting, with stops
- heading wanders inside a geofence
- fuel burns and engine temperature drifts

It injects faults (clock skew, late and very-late delivery, duplicates, gaps) and
anomalies, and every injected anomaly is appended to `Truth`.

**Why build it properly.**
- Alternative 1: replay a recorded real dataset. There's no ground truth for anomalies,
  and no control over fault rates.
- Alternative 2: uniformly random readings. Nothing would be realistic enough to make a
  detector fail in an interesting way. The raw-speed z-score's 160k false positives (P4)
  only showed up because vehicles stop.

---

## P3: Windowing (built before the consumer, because it has no I/O)

**Problem.** We need 1-minute tumbling and 5-minute sliding aggregates per vehicle, in
**event time**, with events arriving out of order, late, or twice.

**Code.** `internal/window/engine.go`

- **Panes.** Every event lands in exactly one 1-minute pane per device. A tumbling window
  *is* a pane. A sliding 5-minute window (hop 1 minute) is `Combine` (`window.go:104`) of
  5 pane summaries. Distance and idle time are stitched across each pane boundary from the
  last point of one pane to the first point of the next.
  - Alternative: keep raw points for every window an event belongs to. Each event belongs
    to 5 sliding windows, so memory is 5 times larger and points are duplicated.
  - Alternative: incremental sums per window. Distance and idle time need points in event
    order, and out-of-order arrival breaks running sums.
  - Panes keep about 60 raw points per device, and `TestSlidingWindowMatchesBruteForce`
    (`engine_test.go:148`) proves the combination equals recomputing from raw points.
- **Watermark** (`:77`) = max event time seen minus a 5 s out-of-order allowance. A pane
  accepts events until `watermark >= end + 30 s allowed lateness` (`closed`, `:84`).
  After that an event is `Late` and goes to the `telemetry.late` topic: **counted, never
  silently dropped.**
- **Dedupe** on (device, event time, seq) inside the pane (`Add`, `:91`).
- **Checkpoint** (`:202`). The safe resume offset is the smallest offset any still-held
  event came from: an open pane, or a closed pane a sliding window still needs. It is
  paired with the max event time **as it was just before that record** (stored per pane at
  `:99`), so a replay starting there makes identical late/on-time decisions.

**What the property tests pin down.**
- `TestBatchingDoesNotChangeResults` (`:186`): decisions depend on event times, never on
  how records were batched.
- `TestCrashAndReplayFromCheckpointMatchesUninterruptedRun` (`:210`): 40 random crash
  points. This test also forced a design rule. Replay can recompute an *already written*
  window from only the suffix of its events after the checkpoint. So **closed windows are
  first-write-wins**. That rule is correct rather than lucky because every window *not yet*
  written at checkpoint time has all its panes at or after the checkpoint offset.

**If removed.** Restore the latest max event time instead of the one at the checkpoint
offset, and replayed events that were on time the first time are judged late. The crash
test fails on the outcome comparison.

---

## P4: Anomaly detection

**Code.** `internal/anomaly/anomaly.go`
- Speed glitches: an **upward** z-score of **acceleration** between consecutive readings (`zcheck`, `:104`).
- Engine temperature: a two-sided z-score.
- Harsh braking: deceleration of 18 km/h/s or more between consecutive in-order readings.
- Geofence: alert on the inside-to-outside transition only.

**The measured failure that shaped it.** The first version scored raw speed. Every stop
looks like a −8σ event, and because anomalous values are kept out of the baseline, the
baseline froze at cruising speed and flagged every stopped reading. The result was
**160,866 false positives**. Glitches also caused false braking alerts: the drop back
from a glitch looks like hard braking. So samples measured from a glitched reading are
skipped (`:136`). Final numbers are in `docs/BENCHMARK.md`.

---

## P2: The consumer, and where exactly-once actually comes from

**Code.** `internal/processor/consumer.go`, `worker.go`, `internal/sink/postgres.go`

1. **One goroutine per partition** behind a bounded channel (`QueueDepth` 2). The poll loop
   *blocks* sending to a slow worker (`consumer.go:286`), stops fetching, and Kafka lag
   grows instead of process memory. `MaxConcurrentFetches(1)` and `FetchMaxBytes` bound
   what franz-go buffers internally.
2. **Postgres decides where a partition resumes**, not the Kafka group offset.
   `AdjustFetchOffsetsFn` (`:77`) seeks each newly assigned partition to its checkpoint.
   `Commit` (`postgres.go`) writes the closed windows and the checkpoint **in one
   transaction**.
   - Alternative: commit Kafka offsets after writing rollups. That's two systems, and a
     crash between them either double-counts or loses data.
   - Alternative: Kafka transactions (exactly-once semantics, EOS). Those only cover
     outputs that are Kafka topics, and the rollups live in Postgres.
3. **Write order** (`worker.go:196` onward): idempotent sinks first, checkpoint last.
   - Redis writes only if newer (Lua, `redis.go:18`).
   - OpenSearch `_id` is deterministic (`opensearch.go:24`).
   - Alerts carry a deterministic id.

   A crash between them causes a replay that rewrites the same keys.
4. **Checkpoints never move backwards** (`postgres.go:94`). A former owner that is slow to
   notice a rebalance can't rewind the checkpoint. Anything it writes is identical anyway,
   because processing is deterministic. **Determinism is what makes zombies harmless.**
5. **Retries keep their outputs.** Outputs stay in `w.pending` until every sink accepts
   them. A unit test found the bug this prevents: the retried batch was skipped by offset
   and its history write was lost.

**Go idioms here.**
- `select` on `r.in <- batch` and `<-ctx.Done()`: a blocking send that can still be cancelled.
- `close(r.in)` tells the worker goroutine no more batches are coming, and it ranges until
  the channel drains, then `close(r.done)` tells the releaser it has finished.
- Every goroutine has exactly one owner that waits for it.

---

## P5: Serving

**Code.** `internal/server`
- `GetVehicleState` reads Redis and falls through to the latest Postgres rollup when Redis
  is empty **or down**.
- `QueryHistory` bounds the range (24 h) and the limit (5,000).
- `StreamAlerts` uses a `Hub`: one Kafka consumer of the alerts topic, fanned out to
  subscribers through bounded buffers. A subscriber whose buffer is full is
  **disconnected** (`Publish`, `:157`), never waited for, so one slow client can't stall
  the rest.
- The HTTP gateway calls the same Go methods, so validation and error codes are identical
  on both transports. Server reflection lets `grpcurl` work without the `.proto` file.

---

## P6: Observability

Metrics are defined in one file, `internal/metrics/metrics.go`:
- events by outcome
- lag per partition
- window close lag
- dedupe rate
- alerts by type
- batch time
- held readings
- end-to-end latency

`deploy/grafana/dashboards/slipstream.json` is provisioned at startup, so there's no
click-ops. Logs are structured JSON via `log/slog`.

---

## P7: Load and backpressure

- `TestBackpressureKeepsMemoryFlat` puts about 600k readings in Kafka ahead of a
  deliberately slow sink. It measures heap growth over a baseline, and requires the
  second half's peak not to exceed the first half's while the backlog stays large.
- `cmd/loadtest` drives a target rate and reads latency and memory from the processor's
  own metrics.

Results are in `docs/BENCHMARK.md`.
