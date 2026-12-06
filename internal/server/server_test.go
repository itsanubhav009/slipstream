package server

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/metrics"
	"github.com/itsanubhav009/slipstream/internal/window"
)

type state struct {
	s   *pb.VehicleState
	err error
}

func (f state) GetState(context.Context, string) (*pb.VehicleState, error) { return f.s, f.err }

type rollups struct{ a *window.Aggregate }

func (f rollups) LatestRollup(context.Context, string) (*window.Aggregate, error) { return f.a, nil }

func code(err error) codes.Code { return status.Code(err) }

func TestStateReadsThroughToPostgresWhenRedisIsEmptyOrDown(t *testing.T) {
	agg := &window.Aggregate{DeviceID: "v", End: 120_000, AvgSpeed: 33}
	for name, st := range map[string]state{"empty": {}, "down": {err: errors.New("connection refused")}} {
		svc := &Service{State: st, Rollups: rollups{agg}}
		res, err := svc.GetVehicleState(context.Background(), &pb.GetVehicleStateRequest{DeviceId: "v"})
		if err != nil || res.State.Source != "postgres" || res.State.SpeedKmh != 33 {
			t.Fatalf("%s: %+v %v", name, res, err)
		}
	}
	svc := &Service{State: state{s: &pb.VehicleState{DeviceId: "v", Source: "redis"}}, Rollups: rollups{agg}}
	if res, _ := svc.GetVehicleState(context.Background(), &pb.GetVehicleStateRequest{DeviceId: "v"}); res.State.Source != "redis" {
		t.Fatal("hot state should win when present")
	}
	svc = &Service{State: state{}, Rollups: rollups{}}
	if _, err := svc.GetVehicleState(context.Background(), &pb.GetVehicleStateRequest{DeviceId: "v"}); code(err) != codes.NotFound {
		t.Fatalf("no data anywhere: %v", err)
	}
}

func TestHistoryValidation(t *testing.T) {
	svc := &Service{}
	for _, req := range []*pb.QueryHistoryRequest{
		{FromMs: 0, ToMs: 1},
		{DeviceId: "v", FromMs: 5, ToMs: 5},
		{DeviceId: "v", FromMs: 0, ToMs: 25 * 3600 * 1000},
		{DeviceId: "v", FromMs: 0, ToMs: 1, Limit: MaxLimit + 1},
	} {
		if _, err := svc.QueryHistory(context.Background(), req); code(err) != codes.InvalidArgument {
			t.Fatalf("%+v: got %v, want InvalidArgument", req, err)
		}
	}
}

func TestHubFiltersByDeviceAndDropsSlowSubscribers(t *testing.T) {
	h := NewHub(2, metrics.NewAPI())
	all, one := h.Subscribe(""), h.Subscribe("v1")
	h.Publish(&pb.Alert{DeviceId: "v1"})
	h.Publish(&pb.Alert{DeviceId: "v2"})
	if len(one.C) != 1 || len(all.C) != 2 {
		t.Fatalf("filtering: one=%d all=%d", len(one.C), len(all.C))
	}
	h.Publish(&pb.Alert{DeviceId: "v3"}) // `all` is full: it is disconnected, not blocked on
	<-all.C
	<-all.C
	if _, open := <-all.C; open {
		t.Fatal("slow subscriber should have been closed")
	}
	h.Unsubscribe(all) // closing twice must not panic
	h.Unsubscribe(one)
}
