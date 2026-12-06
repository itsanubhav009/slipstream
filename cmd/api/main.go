// Command api serves vehicle state, history and live alerts over gRPC (with reflection)
// and HTTP/JSON.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/config"
	"github.com/itsanubhav009/slipstream/internal/metrics"
	"github.com/itsanubhav009/slipstream/internal/server"
	"github.com/itsanubhav009/slipstream/internal/sink"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("api stopped", "err", err)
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
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = rdb.Close() }()
	m := metrics.NewAPI()
	hub := server.NewHub(256, m)
	go func() {
		if err := hub.Run(ctx, cfg.Brokers, cfg.AlertsTopic, log); err != nil {
			log.Error("alert hub", "err", err)
		}
	}()
	svc := &server.Service{
		State:   &sink.Redis{Client: rdb},
		Rollups: &sink.Postgres{Pool: pool},
		History: &sink.OpenSearch{URL: cfg.OpenSearchURL, Index: cfg.HistoryIndex, Client: &http.Client{Timeout: 10 * time.Second}},
		Alerts:  hub,
	}

	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(server.UnaryMetrics(m)), grpc.ChainStreamInterceptor(server.StreamMetrics(m)))
	pb.RegisterSlipstreamServiceServer(gs, svc)
	reflection.Register(gs) // grpcurl can list and call methods without the .proto file
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", config.String("GRPC_ADDR", ":9090"))
	if err != nil {
		return err
	}
	go func() { _ = gs.Serve(lis) }()

	mux := http.NewServeMux()
	mux.Handle("/v1/", server.Gateway(svc))
	mux.Handle("/healthz", server.Gateway(svc))
	mux.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	hs := &http.Server{Addr: config.String("HTTP_ADDR", ":8080"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http", "err", err)
		}
	}()
	log.Info("api started", "grpc", lis.Addr().String(), "http", hs.Addr)

	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = hs.Shutdown(sctx)
	gs.GracefulStop()
	return nil
}
