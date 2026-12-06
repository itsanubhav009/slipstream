package sink

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
	"github.com/itsanubhav009/slipstream/internal/processor"
)

// Kafka publishes alerts and side outputs. Both are at-least-once: a replay can publish
// the same alert again, with the same deterministic id and the same key, so consumers can
// dedupe and per-device order is kept.
type Kafka struct {
	Client        *kgo.Client
	AlertsTopic   string
	LateTopic     string // readings past the allowed lateness
	RejectedTopic string // readings that failed decoding or validation
}

func (k *Kafka) PublishAlerts(ctx context.Context, alerts []*pb.Alert) error {
	if len(alerts) == 0 {
		return nil
	}
	recs := make([]*kgo.Record, 0, len(alerts))
	for _, a := range alerts {
		v, err := proto.Marshal(a)
		if err != nil {
			return err
		}
		recs = append(recs, &kgo.Record{Topic: k.AlertsTopic, Key: []byte(a.DeviceId), Value: v,
			Headers: []kgo.RecordHeader{{Key: "alert-id", Value: []byte(a.Id)}}})
	}
	return k.Client.ProduceSync(ctx, recs...).FirstErr()
}

func (k *Kafka) PublishRejected(ctx context.Context, rejected []processor.Rejected) error {
	if len(rejected) == 0 {
		return nil
	}
	recs := make([]*kgo.Record, 0, len(rejected))
	for _, r := range rejected {
		topic := k.RejectedTopic
		if r.Reason == "late" {
			topic = k.LateTopic
		}
		recs = append(recs, &kgo.Record{Topic: topic, Value: r.Record.Value, Headers: []kgo.RecordHeader{
			{Key: "reason", Value: []byte(r.Reason)},
			{Key: "source-partition", Value: []byte{byte(r.Record.Partition >> 24), byte(r.Record.Partition >> 16), byte(r.Record.Partition >> 8), byte(r.Record.Partition)}},
		}})
	}
	return k.Client.ProduceSync(ctx, recs...).FirstErr()
}

// All combines the four sinks into the processor's Sinks interface.
type All struct {
	*Postgres
	*Redis
	*OpenSearch
	*Kafka
}

var _ processor.Sinks = All{}

// WithoutHistory skips OpenSearch. Only for load tests that isolate the processor's cost.
type WithoutHistory struct{ All }

func (WithoutHistory) WriteHistory(context.Context, []*pb.TelemetryEvent) error { return nil }
