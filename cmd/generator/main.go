// Command generator produces simulated fleet telemetry to Kafka, keyed by device so each
// vehicle's readings stay on one partition.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/itsanubhav009/slipstream/internal/config"
	"github.com/itsanubhav009/slipstream/internal/generator"
)

func main() {
	if err := run(); err != nil {
		slog.Error("generator failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	vehicles := flag.Int("vehicles", 200, "fleet size; each vehicle emits 1 reading per simulated second")
	seconds := flag.Int("seconds", 0, "simulated seconds to produce (0 = until stopped)")
	speedup := flag.Float64("speedup", 1, "simulated seconds per wall second (0 = as fast as possible)")
	seed := flag.Uint64("seed", 1, "random seed")
	realtime := flag.Bool("realtime", true, "start the simulated clock at now instead of the fixed epoch")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.DefaultProduceTopic(cfg.Topic),
		kgo.ProducerLinger(10*time.Millisecond), kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)))
	if err != nil {
		return err
	}
	defer cl.Close()

	gcfg := generator.DefaultConfig(*seed, *vehicles)
	if *realtime {
		gcfg.StartMs = time.Now().UnixMilli()
	}
	fleet := generator.NewFleet(gcfg)
	start := time.Now()
	sent := 0
	for s := 0; *seconds == 0 || s < *seconds; s++ {
		if ctx.Err() != nil {
			break
		}
		for _, e := range fleet.Tick() {
			v, _ := proto.Marshal(e.Event)
			// The record timestamp is the simulated arrival time: the processor validates
			// event times against it instead of against its own clock.
			cl.Produce(ctx, &kgo.Record{Key: []byte(e.Event.DeviceId), Value: v, Timestamp: time.UnixMilli(e.ArrivalMs)}, func(_ *kgo.Record, err error) {
				if err != nil && ctx.Err() == nil {
					log.Error("produce", "err", err)
				}
			})
			sent++
		}
		if *speedup > 0 {
			if wait := time.Duration(float64(s+1)/(*speedup)*float64(time.Second)) - time.Since(start); wait > 0 {
				time.Sleep(wait)
			}
		}
		if s%60 == 59 {
			log.Info("progress", "simulated_seconds", s+1, "records", sent, "records_per_sec", int(float64(sent)/time.Since(start).Seconds()))
		}
	}
	if err := cl.Flush(context.Background()); err != nil {
		return err
	}
	log.Info("done", "records", sent, "injected_anomalies", len(fleet.Truth))
	return nil
}
