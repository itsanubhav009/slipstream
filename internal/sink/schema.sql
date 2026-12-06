-- Closed windows. Immutable once written: the processor inserts with ON CONFLICT DO NOTHING.
CREATE TABLE IF NOT EXISTS rollups (
  device_id               text             NOT NULL,
  window_name             text             NOT NULL CHECK (window_name IN ('1m', '5m')),
  window_start_ms         bigint           NOT NULL,
  window_end_ms           bigint           NOT NULL,
  readings                integer          NOT NULL CHECK (readings > 0),
  avg_speed_kmh           double precision NOT NULL,
  max_speed_kmh           double precision NOT NULL,
  idle_ms                 bigint           NOT NULL,
  distance_km             double precision NOT NULL,
  fuel_burn_pct_per_hour  double precision NOT NULL,
  written_at              timestamptz      NOT NULL DEFAULT now(),
  -- For Grafana and humans; the integer columns are the exact keys.
  window_start            timestamptz GENERATED ALWAYS AS (to_timestamp(window_start_ms / 1000.0)) STORED,
  PRIMARY KEY (device_id, window_name, window_start_ms)
);

CREATE INDEX IF NOT EXISTS rollups_window_start_idx ON rollups (window_name, window_start_ms);

-- Where each partition resumes, written in the same transaction as the rollups it covers.
-- This, not the Kafka group offset, is the source of truth for restarts.
CREATE TABLE IF NOT EXISTS consumer_checkpoints (
  consumer_group     text        NOT NULL,
  topic              text        NOT NULL,
  partition          integer     NOT NULL,
  next_offset        bigint      NOT NULL CHECK (next_offset >= 0),
  -- max event time seen just before next_offset; restoring it makes replay deterministic
  max_event_time_ms  bigint      NOT NULL,
  updated_at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, topic, partition)
);
