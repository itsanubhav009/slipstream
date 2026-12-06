// Package sink holds the processor's outputs: Postgres (rollups + checkpoints, the only
// transactional sink), Redis (hot per-vehicle state), OpenSearch (searchable history) and
// Kafka (alerts and side outputs).
package sink

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/itsanubhav009/slipstream/internal/processor"
	"github.com/itsanubhav009/slipstream/internal/window"
)

//go:embed schema.sql
var schema string

type Postgres struct {
	Pool  *pgxpool.Pool
	Group string
	Topic string
}

// Migrate applies schema.sql under an advisory lock, so processors starting together do
// not race on CREATE TABLE.
func (p *Postgres) Migrate(ctx context.Context) error {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rollback after commit is a no-op
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(81502113)"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, schema); err != nil {
		return fmt.Errorf("schema: %w", err)
	}
	return tx.Commit(ctx)
}

// LoadCheckpoint returns nil if the partition has never been checkpointed.
func (p *Postgres) LoadCheckpoint(ctx context.Context, partition int32) (*processor.Checkpoint, error) {
	c := processor.Checkpoint{Partition: partition}
	err := p.Pool.QueryRow(ctx,
		`SELECT next_offset, max_event_time_ms FROM consumer_checkpoints
		  WHERE consumer_group = $1 AND topic = $2 AND partition = $3`,
		p.Group, p.Topic, partition).Scan(&c.NextOffset, &c.MaxEventTime)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

// Commit writes closed windows and the checkpoint in one transaction.
//
// Rollups are first-write-wins (ON CONFLICT DO NOTHING): a closed window is final, and a
// replay may recompute an already-written window from only part of its events.
// The checkpoint never moves backwards, so a slow former owner of the partition cannot
// rewind it after a rebalance; anything that owner writes is identical anyway, because
// processing is deterministic.
func (p *Postgres) Commit(ctx context.Context, aggs []window.Aggregate, ckpt processor.Checkpoint) error {
	return pgx.BeginFunc(ctx, p.Pool, func(tx pgx.Tx) error {
		if len(aggs) > 0 {
			n := len(aggs)
			dev, win := make([]string, n), make([]string, n)
			start, end, idle, count := make([]int64, n), make([]int64, n), make([]int64, n), make([]int32, n)
			avg, maxs, dist, fuel := make([]float64, n), make([]float64, n), make([]float64, n), make([]float64, n)
			for i, a := range aggs {
				dev[i], win[i], start[i], end[i] = a.DeviceID, a.Window, a.Start, a.End
				count[i], avg[i], maxs[i], idle[i], dist[i], fuel[i] = int32(a.Count), a.AvgSpeed, a.MaxSpeed, a.IdleMs, a.DistanceKm, a.FuelBurnPctH
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO rollups (device_id, window_name, window_start_ms, window_end_ms, readings,
				                      avg_speed_kmh, max_speed_kmh, idle_ms, distance_km, fuel_burn_pct_per_hour)
				 SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::int[],
				                      $6::float8[], $7::float8[], $8::bigint[], $9::float8[], $10::float8[])
				 ON CONFLICT (device_id, window_name, window_start_ms) DO NOTHING`,
				dev, win, start, end, count, avg, maxs, idle, dist, fuel); err != nil {
				return fmt.Errorf("rollups: %w", err)
			}
		}
		_, err := tx.Exec(ctx,
			`INSERT INTO consumer_checkpoints (consumer_group, topic, partition, next_offset, max_event_time_ms)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (consumer_group, topic, partition) DO UPDATE
			   SET next_offset = EXCLUDED.next_offset, max_event_time_ms = EXCLUDED.max_event_time_ms, updated_at = now()
			 WHERE consumer_checkpoints.next_offset <= EXCLUDED.next_offset`,
			p.Group, p.Topic, ckpt.Partition, ckpt.NextOffset, ckpt.MaxEventTime)
		return err
	})
}

// LatestRollup is the read-through fallback for vehicle state when Redis has no entry.
func (p *Postgres) LatestRollup(ctx context.Context, deviceID string) (*window.Aggregate, error) {
	a := window.Aggregate{DeviceID: deviceID}
	err := p.Pool.QueryRow(ctx,
		`SELECT window_name, window_start_ms, window_end_ms, readings, avg_speed_kmh, max_speed_kmh, idle_ms, distance_km, fuel_burn_pct_per_hour
		   FROM rollups WHERE device_id = $1 AND window_name = '1m'
		  ORDER BY window_start_ms DESC LIMIT 1`, deviceID).
		Scan(&a.Window, &a.Start, &a.End, &a.Count, &a.AvgSpeed, &a.MaxSpeed, &a.IdleMs, &a.DistanceKm, &a.FuelBurnPctH)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &a, err
}
