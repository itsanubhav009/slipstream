package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	pb "github.com/itsanubhav009/slipstream/gen/slipstream/v1"
)

// OpenSearch talks to the REST API directly: the bulk and search endpoints are small
// enough that a client library would add more to explain than it saves.
type OpenSearch struct {
	URL    string // e.g. http://localhost:9200
	Index  string
	Client *http.Client
}

// DocID makes indexing idempotent: a replayed reading overwrites itself.
func DocID(e *pb.TelemetryEvent) string {
	return fmt.Sprintf("%s:%d:%d", e.DeviceId, e.EventTimeMs, e.Seq)
}

type doc struct {
	DeviceID    string     `json:"device_id"`
	Seq         uint64     `json:"seq"`
	EventTime   int64      `json:"event_time"`
	Location    [2]float64 `json:"location"` // GeoJSON order: [lon, lat]
	SpeedKmh    float64    `json:"speed_kmh"`
	FuelPct     float64    `json:"fuel_pct"`
	EngineTempC float64    `json:"engine_temp_c"`
	FaultCodes  []string   `json:"fault_codes,omitempty"`
}

const mapping = `{
  "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s"},
  "mappings": {"properties": {
    "device_id": {"type": "keyword"},
    "seq": {"type": "long"},
    "event_time": {"type": "date", "format": "epoch_millis"},
    "location": {"type": "geo_point"},
    "speed_kmh": {"type": "float"},
    "fuel_pct": {"type": "float"},
    "engine_temp_c": {"type": "float"},
    "fault_codes": {"type": "keyword"}
  }}
}`

func (o *OpenSearch) do(ctx context.Context, method, path, contentType string, body io.Reader) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(o.URL, "/")+path, body)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", contentType)
	res, err := o.Client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	return b, res.StatusCode, err
}

// EnsureIndex creates the index with its mapping if it does not exist.
func (o *OpenSearch) EnsureIndex(ctx context.Context) error {
	b, code, err := o.do(ctx, http.MethodPut, "/"+o.Index, "application/json", strings.NewReader(mapping))
	if err != nil {
		return err
	}
	if code >= 300 && !bytes.Contains(b, []byte("resource_already_exists_exception")) {
		return fmt.Errorf("create index: %d %s", code, b)
	}
	return nil
}

func (o *OpenSearch) WriteHistory(ctx context.Context, events []*pb.TelemetryEvent) error {
	if len(events) == 0 {
		return nil
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, e := range events {
		if err := enc.Encode(map[string]any{"index": map[string]string{"_index": o.Index, "_id": DocID(e)}}); err != nil {
			return err
		}
		if err := enc.Encode(doc{e.DeviceId, e.Seq, e.EventTimeMs, [2]float64{e.Lon, e.Lat}, e.SpeedKmh, e.FuelPct, e.EngineTempC, e.FaultCodes}); err != nil {
			return err
		}
	}
	b, code, err := o.do(ctx, http.MethodPost, "/_bulk", "application/x-ndjson", &buf)
	if err != nil {
		return err
	}
	if code >= 300 {
		return fmt.Errorf("bulk: %d %s", code, truncate(b))
	}
	var res struct {
		Errors bool `json:"errors"`
		Items  []map[string]struct {
			Status int             `json:"status"`
			Error  json.RawMessage `json:"error"`
		} `json:"items"`
	}
	if err := json.Unmarshal(b, &res); err != nil {
		return err
	}
	if res.Errors {
		// Partial failure: report the first item error. The whole batch is retried, which is
		// safe because every document id is deterministic.
		for _, it := range res.Items {
			for _, r := range it {
				if r.Status >= 300 {
					return fmt.Errorf("bulk item %d: %s", r.Status, truncate(r.Error))
				}
			}
		}
	}
	return nil
}

// Query returns a device's readings in [fromMs, toMs], oldest first.
func (o *OpenSearch) Query(ctx context.Context, deviceID string, fromMs, toMs int64, limit int) ([]*pb.TelemetryEvent, error) {
	q := map[string]any{
		"size": limit,
		"sort": []any{map[string]string{"event_time": "asc"}, map[string]string{"seq": "asc"}},
		"query": map[string]any{"bool": map[string]any{"filter": []any{
			map[string]any{"term": map[string]string{"device_id": deviceID}},
			map[string]any{"range": map[string]any{"event_time": map[string]int64{"gte": fromMs, "lte": toMs}}},
		}}},
	}
	body, _ := json.Marshal(q)
	b, code, err := o.do(ctx, http.MethodPost, "/"+o.Index+"/_search", "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if code >= 300 {
		return nil, fmt.Errorf("search: %d %s", code, truncate(b))
	}
	var res struct {
		Hits struct {
			Hits []struct {
				Source doc `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(b, &res); err != nil {
		return nil, err
	}
	out := make([]*pb.TelemetryEvent, 0, len(res.Hits.Hits))
	for _, h := range res.Hits.Hits {
		d := h.Source
		out = append(out, &pb.TelemetryEvent{DeviceId: d.DeviceID, Seq: d.Seq, EventTimeMs: d.EventTime, Lon: d.Location[0], Lat: d.Location[1],
			SpeedKmh: d.SpeedKmh, FuelPct: d.FuelPct, EngineTempC: d.EngineTempC, FaultCodes: d.FaultCodes})
	}
	return out, nil
}

// Refresh makes recent writes searchable immediately (tests only; production relies on the 1 s refresh).
func (o *OpenSearch) Refresh(ctx context.Context) error {
	_, code, err := o.do(ctx, http.MethodPost, "/"+o.Index+"/_refresh", "application/json", nil)
	if err == nil && code >= 300 {
		err = fmt.Errorf("refresh: %d", code)
	}
	return err
}

func truncate(b []byte) string {
	if len(b) > 400 {
		return string(b[:400]) + "..."
	}
	return string(b)
}
