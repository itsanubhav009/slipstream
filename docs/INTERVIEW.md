# The 15 hardest questions about Slipstream

Questions 11 to 15 have honest answers that are **limitations**, stated plainly along with
what I'd do with more time.

---

**1. Your consumer is at-least-once. How are the aggregates exactly-once?**

Three things together. First, the checkpoint (offset plus watermark) is written in the
**same Postgres transaction** as the closed windows it covers
(`internal/sink/postgres.go`, `Commit`). Second, replay from a checkpoint is
deterministic: decisions depend only on event times and record timestamps, never the wall
clock. Third, closed windows are **first-write-wins** (`ON CONFLICT DO NOTHING`,
`postgres.go:84`). Proven against real Redpanda with SIGKILL and a rebalance
(`TestKillRestartAndRebalanceAgainstRealKafka`): 1,384 windows identical to an
uninterrupted run.

**2. Why is the checkpoint in Postgres and not the Kafka committed offset?**

Because the state it protects is in Postgres. Committing Kafka offsets after writing
rollups creates two commit points, and a crash between them either re-reads and
double-counts or skips and loses. Kafka transactions only make Kafka-to-Kafka pipelines
atomic. Storing the position next to the data turns "write results, then record
progress" into one atomic step. `AdjustFetchOffsetsFn` (`consumer.go:77`) seeks to it on
assignment. I still commit to Kafka nowhere; that's a gap for tooling, covered in question 14.

**3. Why must the checkpoint carry the watermark, and why the watermark *at* that offset?**

Lateness decisions depend on the watermark. If a replay started with an empty watermark,
very late events would be accepted. If it started with the *latest* watermark, events that
were on time the first time would now be judged late. So each pane records the max event
time as it was just before its first record (`engine.go:99`), and the checkpoint returns
the value belonging to the smallest held offset (`engine.go:202`). A replay from there
reproduces every original decision, which `TestCrashAndReplayFromCheckpoint...` checks
outcome by outcome.

**4. Why first-write-wins? Isn't upsert more natural?**

A test proved upsert wrong. After a restart, the checkpoint can sit *inside* a window that
was already written, because a later sliding window still needed the pane. Replaying from
there recomputes that window from a suffix of its events, a partial value. Upsert would
overwrite the correct row with it. First-write-wins is safe because every window *not
yet* written at checkpoint time has all of its panes at or after the checkpoint offset, so
its first write is always complete.

**5. How do sliding windows work without storing every point five times?**

Panes. Each event lands in one 1-minute pane per device. A 5-minute window is `Combine`
over 5 pane summaries (`window.go:104`), which stitches distance and idle time across each
boundary using the last point of one pane and the first point of the next. Memory is about
60 points per device. `TestSlidingWindowMatchesBruteForce` proves equality with
recomputation from raw points.

**6. What happens to a reading that arrives 3 minutes late?**

Its pane closed when the watermark passed end + 30 s, so `Add` returns `Late` and the
record goes to `telemetry.late` with a reason header. It's counted in
`slipstream_events_total{outcome="late"}`, so it's visible, never silently dropped. One
that arrives 20 s late, within the allowed lateness, still updates its window.

**7. A device's clock is an hour fast. What breaks?**

Without validation, everything: its readings push the partition's watermark an hour ahead,
every window closes early, and every honest reading becomes late. `Validate`
(`worker.go:134`) rejects readings dated more than 60 s after their **Kafka record
timestamp** (`:140`). I use the record timestamp rather than the processor's clock so the
decision is the same on replay.

**8. How does backpressure work, concretely?**

Each partition worker has a channel of depth 2. The poll loop's send to it blocks
(`consumer.go:286`), so the loop stops polling and franz-go stops fetching
(`MaxConcurrentFetches(1)`, bounded fetch bytes). The backlog stays in Kafka and lag grows.
Measured: 532k records of lag with heap growth of 37 MB, flat across the run.

**9. A rebalance happens while a worker is mid-batch. Walk me through it.**

`BlockRebalanceOnPoll` means a rebalance can only take effect between my dispatch and
`AllowRebalance()`, never while I'm sending to a channel I might close. On revoke,
`release` (`consumer.go:138`) closes the worker's channel, waits for it to finish its queue,
and writes a final checkpoint. On *lost* (the group already reassigned the partition), it
cancels at once and writes nothing more. If a former owner does write late, the checkpoint
can't move backwards (`postgres.go:94`), and its rollups are identical to the new owner's,
because processing is deterministic.

**10. Why is the speed anomaly an upward z-score of acceleration rather than of speed?**

I measured it. On raw speed, every stop is a large negative z. Because anomalous values
are kept out of the baseline (so one spike can't hide the next), the baseline froze at
cruising speed and every stopped reading fired: **160,866 false positives for 410 real
glitches**. A glitch is physically impossible acceleration, so I score acceleration,
upward only. I also skip the sample measured *from* a glitch, which otherwise looked like
harsh braking (`anomaly.go:136`). Final precision and recall are 1.000 and 0.954.

---

**11. Limitation: alerts are not exactly-once, and can differ after a restart.**

Alert ids are deterministic, so a replayed alert can be deduped downstream. But the
detectors' rolling baselines (120 readings per vehicle) are **not in the checkpoint**.
After a restart they warm up again, so near the restart point an alert can be missed or
appear when it otherwise wouldn't. My crash test deliberately does not assert equal alerts
for this reason. *With more time:* snapshot detector state per device into Postgres with
the checkpoint, or replay further back, one baseline-window's worth of readings, before the
checkpoint without emitting, to rebuild state.

**12. Limitation: OpenSearch is the throughput ceiling.**

Measured on one 4-vCPU runner: the processor alone sustains 50k/s with p99 of 145 ms, but
indexing every reading into single-node OpenSearch drops it to 43k/s with p95 of 12.8 s.
*With more time:* index history from a separate consumer group, so search can lag without
delaying hot state and alerts; use larger bulk requests; give search its own nodes; or
index downsampled history.

**13. Limitation: a hot partition or an idle one.**

The watermark is per partition and only advances when that partition receives events. A
partition whose vehicles all go quiet never closes its last windows until new data
arrives. A skewed key (one chatty device) can't be split, because per-device order
requires one partition. *With more time:* idle-partition detection that advances the
watermark from record timestamps after a timeout, documented as trading completeness for
timeliness.

**14. Limitation: operational gaps.**

Kafka group offsets are never committed, so `rpk group describe` shows no progress. Lag is
only visible through my own metric. The geofence is one hard-coded circle, not
per-vehicle polygons. There is no schema registry, so a producer changing the protobuf
incompatibly is only caught as "undecodable" in the rejected topic. *With more time:*
commit Kafka offsets best-effort after the Postgres commit, load geofences per fleet from
Postgres, and add `buf breaking` against `main` in CI.

**15. Limitation: what the numbers do and don't show.**

The anomaly thresholds were tuned on the same generator they're scored against, so
precision and recall are in-distribution and optimistic. The load test ran everything on
one 4-vCPU machine. Nothing has been run on real vehicle data or across multiple brokers.
*With more time:* a held-out generator seed with different fault rates for scoring, a
public telemetry dataset for a sanity check, and a three-broker load test.
