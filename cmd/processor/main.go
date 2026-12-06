// Command processor consumes telemetry, windows it, detects anomalies, and writes rollups,
// hot state, history, alerts and side outputs.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/itsanubhav009/slipstream/internal/config"
	"github.com/itsanubhav009/slipstream/internal/metrics"
	"github.com/itsanubhav009/slipstream/internal/processor"
	"github.com/itsanubhav009/slipstream/internal/sink"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(log); err != nil {
		log.Error("processor stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	group := config.String("CONSUMER_GROUP", "slipstream-processor")
	pg := &sink.Postgres{Pool: pool, Group: group, Topic: cfg.Topic}
	if err := pg.Migrate(ctx); err != nil {
		return err
	}
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = rdb.Close() }()
	search := &sink.OpenSearch{URL: cfg.OpenSearchURL, Index: cfg.HistoryIndex, Client: &http.Client{Timeout: 30 * time.Second}}
	if err := search.EnsureIndex(ctx); err != nil {
		return err
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		return err
	}
	defer producer.Close()
	all := sink.All{Postgres: pg, Redis: &sink.Redis{Client: rdb}, OpenSearch: search,
		Kafka: &sink.Kafka{Client: producer, AlertsTopic: cfg.AlertsTopic, LateTopic: cfg.LateTopic, RejectedTopic: cfg.RejectedTopic}}
	var sinks processor.Sinks = all
	if config.String("HISTORY", "on") == "off" {
		// Load-test switch: measures the processor without OpenSearch indexing in the path.
		sinks = sink.WithoutHistory{All: all}
		log.Warn("history sink disabled (HISTORY=off)")
	}

	m := metrics.NewProcessor()
	ccfg := processor.DefaultConsumerConfig(cfg.Brokers)
	ccfg.Topic, ccfg.Group = cfg.Topic, group
	ccfg.Worker.CheckpointEvery = config.Duration("CHECKPOINT_EVERY", 5*time.Second)
	consumer, err := processor.NewConsumer(ccfg, sinks, pg, m, log)
	if err != nil {
		return err
	}

	srv := &http.Server{Addr: config.String("METRICS_ADDR", ":9101"), Handler: promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "err", err)
		}
	}()
	defer func() { _ = srv.Close() }()

	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	log.Info("processor started", "brokers", cfg.Brokers, "topic", cfg.Topic, "group", group)

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	deadline := config.Duration("SHUTDOWN_DEADLINE", 20*time.Second)
	log.Info("shutting down: draining partitions", "deadline", deadline.String())
	select {
	case err := <-done:
		log.Info("drained and checkpointed")
		return err
	case <-time.After(deadline):
		// Nothing durable is lost: uncommitted work is replayed from the last checkpoint by
		// the partition's next owner. What is lost is the time to redo it.
		log.Error("shutdown deadline passed; exiting without a final checkpoint", "replay_from", "last committed checkpoint per partition")
		return errors.New("shutdown deadline exceeded")
	}
}
