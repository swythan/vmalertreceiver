package vmalertreceiver

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"net/http/httptest"
	"testing"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/featuregate"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestWriteTelemetry(t *testing.T) {
	for name, enabled := range map[string]bool{"default": false, "newReceiverMetrics": true} {
		t.Run(name, func(t *testing.T) {
			gate := receiverhelper.NewReceiverMetricsGate
			original := gate.IsEnabled()
			if err := featuregate.GlobalRegistry().Set(gate.ID(), enabled); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := featuregate.GlobalRegistry().Set(gate.ID(), original); err != nil {
					t.Error(err)
				}
			})
			checkWriteTelemetry(t)
		})
	}
}

func checkWriteTelemetry(t *testing.T) {
	reader := metric.NewManualReader()
	provider := metric.NewMeterProvider(metric.WithReader(reader))
	defer func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	factory := NewFactory()
	set := receivertest.NewNopSettings(factory.Type())
	set.MeterProvider = provider
	cfg := factory.CreateDefaultConfig().(*Config)
	cfg.MaxPoints = 3
	var downstream error
	next, err := consumer.NewMetrics(func(_ context.Context, metrics pmetric.Metrics) error {
		// A mutating processor may take ownership of the batch.
		metrics.ResourceMetrics().RemoveIf(func(pmetric.ResourceMetrics) bool { return true })
		return downstream
	})
	if err != nil {
		t.Fatal(err)
	}
	rc, err := factory.CreateMetrics(t.Context(), set, cfg, next)
	if err != nil {
		t.Fatal(err)
	}
	send := func(data []byte, enc string, status int) {
		t.Helper()
		r := httptest.NewRequest("POST", "/api/v1/write", bytes.NewReader(data))
		r.Header.Set("Content-Type", "application/x-protobuf")
		r.Header.Set("Content-Encoding", enc)
		w := httptest.NewRecorder()
		rc.(*input).write(w, r)
		if w.Code != status {
			t.Fatalf("got %d want %d", w.Code, status)
		}
	}
	batch := func(sampleCount int) []byte {
		writeReq := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: "probe"}},
			Samples: make([]prompb.Sample, sampleCount),
		}}}
		payload, err := writeReq.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return snappy.Encode(nil, payload)
	}
	send(batch(2), "snappy", 204)
	in := rc.(*input)
	for range cfg.MaxConcurrentRequests {
		in.inFlight <- struct{}{}
	}
	send(batch(1), "snappy", 503)
	for range cfg.MaxConcurrentRequests {
		<-in.inFlight
	}
	send(batch(0), "gzip", 415)
	send(batch(4), "snappy", 413)
	send([]byte{255}, "snappy", 400)
	send(snappy.Encode(nil, []byte{255}), "snappy", 400)
	send(snappy.Encode(nil, []byte{10, 0}), "snappy", 422)
	downstream = consumererror.NewDownstream(errors.New("busy"))
	send(batch(3), "snappy", 503)
	downstream = consumererror.NewDownstream(consumererror.NewPermanent(errors.New("invalid")))
	send(batch(1), "snappy", 422)
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			sum, ok := metric.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, pt := range sum.DataPoints {
				if pt.Value == 0 {
					continue
				}
				if metric.Name == "otelcol_receiver_vmalert_rejected_requests" {
					reason, _ := pt.Attributes.Value(attribute.Key("reason"))
					if pt.Attributes.Len() != 2 {
						t.Fatalf("unexpected attributes: %v", pt.Attributes)
					}
					got[reason.AsString()] += pt.Value
				} else {
					got[metric.Name] += pt.Value
				}
			}
		}
	}
	want := map[string]int64{
		"otelcol_receiver_accepted_metric_points": 2,
		"otelcol_receiver_refused_metric_points":  4,
		"limit":                                   1,
		"unsupported":                             1,
		"invalid":                                 3,
	}
	want["overloaded"] = 1
	if receiverhelper.NewReceiverMetricsGate.IsEnabled() {
		want["otelcol_receiver_requests"] = 9
	}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}
