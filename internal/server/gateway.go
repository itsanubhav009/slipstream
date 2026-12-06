package server

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/metrics"
)

// Gateway exposes the same Service over HTTP/JSON. Handlers call the Go methods directly,
// so validation and error codes are identical on both transports.
func Gateway(s *Service) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/vehicles/{id}/state", func(w http.ResponseWriter, r *http.Request) {
		res, err := s.GetVehicleState(r.Context(), &pb.GetVehicleStateRequest{DeviceId: r.PathValue("id")})
		reply(w, res, err)
	})
	mux.HandleFunc("GET /v1/vehicles/{id}/history", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		from, err1 := strconv.ParseInt(q.Get("from_ms"), 10, 64)
		to, err2 := strconv.ParseInt(q.Get("to_ms"), 10, 64)
		limit, _ := strconv.Atoi(q.Get("limit"))
		if err1 != nil || err2 != nil {
			http.Error(w, "from_ms and to_ms must be integers (unix milliseconds)", http.StatusBadRequest)
			return
		}
		res, err := s.QueryHistory(r.Context(), &pb.QueryHistoryRequest{DeviceId: r.PathValue("id"), FromMs: from, ToMs: to, Limit: int32(limit)})
		reply(w, res, err)
	})
	// Server-sent events: the HTTP counterpart of the StreamAlerts server stream.
	mux.HandleFunc("GET /v1/alerts/stream", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		sub := s.Alerts.Subscribe(r.URL.Query().Get("device_id"))
		defer s.Alerts.Unsubscribe(sub)
		flusher.Flush()
		for {
			select {
			case <-r.Context().Done():
				return
			case a, ok := <-sub.C:
				if !ok {
					return
				}
				b, _ := protojson.Marshal(a)
				if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
					return // client went away
				}
				flusher.Flush()
			}
		}
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	return mux
}

func reply(w http.ResponseWriter, m proto.Message, err error) {
	if err != nil {
		st := status.Convert(err)
		http.Error(w, st.Message(), httpStatus(st.Code().String()))
		return
	}
	b, err := protojson.MarshalOptions{EmitUnpopulated: true}.Marshal(m)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func httpStatus(code string) int {
	switch code {
	case "InvalidArgument":
		return http.StatusBadRequest
	case "NotFound":
		return http.StatusNotFound
	case "Unavailable":
		return http.StatusServiceUnavailable
	case "ResourceExhausted":
		return http.StatusTooManyRequests
	default:
		return http.StatusInternalServerError
	}
}

// Interceptors record per-RPC counts and latency.
func UnaryMetrics(m *metrics.API) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		start := time.Now()
		res, err := h(ctx, req)
		m.Requests.WithLabelValues(info.FullMethod, status.Code(err).String()).Inc()
		m.Latency.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
		return res, err
	}
}

func StreamMetrics(m *metrics.API) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
		err := h(srv, ss)
		m.Requests.WithLabelValues(info.FullMethod, status.Code(err).String()).Inc()
		return err
	}
}
