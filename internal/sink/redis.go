package sink

import (
	"context"
	"errors"
	"strconv"

	"github.com/redis/go-redis/v9"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
)

// newerOnly writes a vehicle's state only if the reading is newer than what is stored.
// That makes the write idempotent (a replay rewrites the same values) and order-safe
// (a late reading cannot overwrite a fresher one).
var newerOnly = redis.NewScript(`
local cur = redis.call('HGET', KEYS[1], 't')
if cur and tonumber(cur) >= tonumber(ARGV[1]) then return 0 end
redis.call('HSET', KEYS[1], 't', ARGV[1], 'lat', ARGV[2], 'lon', ARGV[3], 'speed', ARGV[4], 'fuel', ARGV[5], 'temp', ARGV[6])
return 1
`)

type Redis struct {
	Client *redis.Client
}

func VehicleKey(deviceID string) string { return "vehicle:{" + deviceID + "}" }

func f(x float64) string { return strconv.FormatFloat(x, 'g', -1, 64) }

func (r *Redis) UpdateHotState(ctx context.Context, events []*pb.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	// One write per vehicle per batch: only the newest reading can win anyway.
	newest := map[string]*pb.TelemetryEvent{}
	for _, e := range events {
		if cur, ok := newest[e.DeviceId]; !ok || e.EventTimeMs > cur.EventTimeMs {
			newest[e.DeviceId] = e
		}
	}
	run := func() error {
		pipe := r.Client.Pipeline()
		for id, e := range newest {
			newerOnly.EvalSha(ctx, pipe, []string{VehicleKey(id)},
				e.EventTimeMs, f(e.Lat), f(e.Lon), f(e.SpeedKmh), f(e.FuelPct), f(e.EngineTempC))
		}
		_, err := pipe.Exec(ctx)
		return err
	}
	err := run()
	if err != nil && redis.HasErrorPrefix(err, "NOSCRIPT") {
		// First use after a Redis restart: load the script, then retry once.
		if err := newerOnly.Load(ctx, r.Client).Err(); err != nil {
			return err
		}
		err = run()
	}
	return err
}

// GetState returns nil when the vehicle has no hot state.
func (r *Redis) GetState(ctx context.Context, deviceID string) (*pb.VehicleState, error) {
	m, err := r.Client.HGetAll(ctx, VehicleKey(deviceID)).Result()
	if err != nil {
		return nil, err
	}
	if len(m) == 0 {
		return nil, nil
	}
	num := func(k string) (float64, error) { return strconv.ParseFloat(m[k], 64) }
	var errs []error
	get := func(k string) float64 {
		v, err := num(k)
		errs = append(errs, err)
		return v
	}
	t, err := strconv.ParseInt(m["t"], 10, 64)
	s := &pb.VehicleState{
		DeviceId: deviceID, EventTimeMs: t, Lat: get("lat"), Lon: get("lon"),
		SpeedKmh: get("speed"), FuelPct: get("fuel"), EngineTempC: get("temp"), Source: "redis",
	}
	return s, errors.Join(append(errs, err)...)
}
