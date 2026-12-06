// Package server is the serving layer: a gRPC service and a thin HTTP/JSON gateway over
// the same methods, reading hot state from Redis (Postgres as read-through fallback),
// history from OpenSearch, and live alerts from Kafka.
package server

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/metrics"
	"github.com/itsanubhav009/slipstream/internal/window"
)

type StateStore interface {
	GetState(ctx context.Context, deviceID string) (*pb.VehicleState, error)
}

type RollupStore interface {
	LatestRollup(ctx context.Context, deviceID string) (*window.Aggregate, error)
}

type HistoryStore interface {
	Query(ctx context.Context, deviceID string, fromMs, toMs int64, limit int) ([]*pb.TelemetryEvent, error)
}

const (
	MaxHistoryRange = 24 * time.Hour
	DefaultLimit    = 500
	MaxLimit        = 5_000
)

type Service struct {
	pb.UnimplementedSlipstreamServiceServer
	State   StateStore
	Rollups RollupStore
	History HistoryStore
	Alerts  *Hub
}

func (s *Service) GetVehicleState(ctx context.Context, req *pb.GetVehicleStateRequest) (*pb.GetVehicleStateResponse, error) {
	if req.DeviceId == "" {
		return nil, status.Error(codes.InvalidArgument, "device_id is required")
	}
	st, err := s.State.GetState(ctx, req.DeviceId)
	if err != nil {
		// Redis down is not fatal: fall through to the durable store.
		slog.WarnContext(ctx, "hot state unavailable; reading through to Postgres", "err", err)
	}
	if st != nil {
		return &pb.GetVehicleStateResponse{State: st}, nil
	}
	agg, err := s.Rollups.LatestRollup(ctx, req.DeviceId)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "rollups: %v", err)
	}
	if agg == nil {
		return nil, status.Errorf(codes.NotFound, "no data for %s", req.DeviceId)
	}
	// A rollup has no position; it says how the vehicle was moving in its last closed minute.
	return &pb.GetVehicleStateResponse{State: &pb.VehicleState{
		DeviceId: req.DeviceId, EventTimeMs: agg.End, SpeedKmh: agg.AvgSpeed, Source: "postgres",
	}}, nil
}

func (s *Service) QueryHistory(ctx context.Context, req *pb.QueryHistoryRequest) (*pb.QueryHistoryResponse, error) {
	switch {
	case req.DeviceId == "":
		return nil, status.Error(codes.InvalidArgument, "device_id is required")
	case req.FromMs >= req.ToMs:
		return nil, status.Error(codes.InvalidArgument, "from_ms must be before to_ms")
	case time.Duration(req.ToMs-req.FromMs)*time.Millisecond > MaxHistoryRange:
		return nil, status.Errorf(codes.InvalidArgument, "range is limited to %s", MaxHistoryRange)
	case req.Limit < 0 || req.Limit > MaxLimit:
		return nil, status.Errorf(codes.InvalidArgument, "limit must be 0..%d", MaxLimit)
	}
	limit := int(req.Limit)
	if limit == 0 {
		limit = DefaultLimit
	}
	evs, err := s.History.Query(ctx, req.DeviceId, req.FromMs, req.ToMs, limit)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "history: %v", err)
	}
	return &pb.QueryHistoryResponse{Events: evs}, nil
}

func (s *Service) StreamAlerts(req *pb.StreamAlertsRequest, stream pb.SlipstreamService_StreamAlertsServer) error {
	sub := s.Alerts.Subscribe(req.DeviceId)
	defer s.Alerts.Unsubscribe(sub)
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case a, ok := <-sub.C:
			if !ok {
				return status.Error(codes.ResourceExhausted, "subscriber fell too far behind and was disconnected")
			}
			if err := stream.Send(&pb.StreamAlertsResponse{Alert: a}); err != nil {
				return err
			}
		}
	}
}

// Hub reads the alerts topic once and fans it out to every subscriber, instead of one
// Kafka consumer per open stream. Each subscriber has a bounded buffer; one that cannot
// keep up is disconnected rather than allowed to grow memory or stall everyone else.
type Hub struct {
	mu      sync.Mutex
	subs    map[*Subscription]struct{}
	buffer  int
	metrics *metrics.API
}

type Subscription struct {
	C        chan *pb.Alert
	deviceID string
	closed   bool
}

func NewHub(buffer int, m *metrics.API) *Hub {
	return &Hub{subs: map[*Subscription]struct{}{}, buffer: buffer, metrics: m}
}

func (h *Hub) Subscribe(deviceID string) *Subscription {
	s := &Subscription{C: make(chan *pb.Alert, h.buffer), deviceID: deviceID}
	h.mu.Lock()
	h.subs[s] = struct{}{}
	h.mu.Unlock()
	h.metrics.Streams.Inc()
	return s
}

func (h *Hub) Unsubscribe(s *Subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
		h.metrics.Streams.Dec()
		if !s.closed {
			s.closed = true
			close(s.C)
		}
	}
}

// Publish never blocks.
func (h *Hub) Publish(a *pb.Alert) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		if s.closed || (s.deviceID != "" && s.deviceID != a.DeviceId) {
			continue
		}
		select {
		case s.C <- a:
		default:
			h.metrics.Dropped.Inc()
			s.closed = true
			close(s.C) // the stream handler sees the closed channel and ends the RPC
		}
	}
}

// Run tails the alerts topic from its end until ctx is cancelled.
func (h *Hub) Run(ctx context.Context, brokers []string, topic string, log *slog.Logger) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	if err != nil {
		return err
	}
	defer cl.Close()
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(_ string, _ int32, err error) {
			if !errors.Is(err, context.Canceled) {
				log.Error("alerts fetch", "err", err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			a := &pb.Alert{}
			if err := proto.Unmarshal(r.Value, a); err != nil {
				log.Error("undecodable alert", "offset", r.Offset, "err", err)
				return
			}
			h.Publish(a)
		})
	}
}
