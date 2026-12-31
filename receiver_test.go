package vmalertreceiver

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestHTTP(t *testing.T) {
	f := NewFactory()
	cfg := f.CreateDefaultConfig().(*Config)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.NetAddr.Endpoint = ln.Addr().String()
	ln.Close()
	cfg.MaxRequestBodySize = 4096
	out := make(chan pmetric.Metrics, 10)
	next, err := consumer.NewMetrics(func(_ context.Context, md pmetric.Metrics) error {
		switch md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Name() {
		case "retry":
			return errors.New("busy")
		case "reject":
			return consumererror.NewPermanent(errors.New("invalid"))
		}
		out <- md
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rc, err := f.CreateMetrics(t.Context(), receivertest.NewNopSettings(f.Type()), cfg, next)
	if err != nil {
		t.Fatal(err)
	}
	if err := rc.Start(t.Context(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer rc.Shutdown(context.Background())
	client := http.Client{Timeout: 5 * time.Second}
	send := func(enc, typ string, data []byte, want int) {
		t.Helper()
		req, err := http.NewRequest("POST", "http://"+cfg.NetAddr.Endpoint+"/api/v1/write", bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", typ)
		req.Header.Set("Content-Encoding", enc)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s: status %d want %d", enc, resp.StatusCode, want)
		}
	}
	const typ = "application/x-protobuf"
	ts := prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "job:rate5m"}, {Name: "job", Value: "test"}, {Name: "instance", Value: "a"}}, Samples: []prompb.Sample{{Timestamp: 1234, Value: 2.5}, {Timestamp: 5678, Value: math.Float64frombits(value.StaleNaN)}, {Timestamp: 9876, Value: math.NaN()}}}
	payload := func(series ...prompb.TimeSeries) []byte {
		b, err := (&prompb.WriteRequest{Timeseries: series}).Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	z, err := zstd.NewWriter(nil, zstd.WithWindowSize(4096))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	raw := payload(ts)
	for enc, data := range map[string][]byte{"zstd": z.EncodeAll(raw, nil), "snappy": snappy.Encode(nil, raw)} {
		send(enc, typ, data, 204)
		select {
		case md := <-out:
			m := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0)
			pts := m.Gauge().DataPoints()
			if m.Name() != "job:rate5m" || pts.Len() != 3 || pts.At(0).Timestamp() != 1234000000 || pts.At(0).DoubleValue() != 2.5 || !pts.At(1).Flags().NoRecordedValue() || pts.At(2).Flags().NoRecordedValue() || !math.IsNaN(pts.At(2).DoubleValue()) {
				t.Fatal("incorrect gauge")
			}
			attrs := pts.At(0).Attributes().AsRaw()
			if len(attrs) != 2 || attrs["job"] != "test" || attrs["instance"] != "a" {
				t.Fatal(attrs)
			}
		default:
			t.Fatal("no metrics")
		}
	}
	send("snappy", typ+";proto=io.prometheus.write.v2.Request", snappy.Encode(nil, raw), 415)
	send("snappy", typ, []byte{255}, 400)
	send("zstd", typ, []byte("bad"), 400)
	send("snappy", typ, snappy.Encode(nil, make([]byte, 5000)), 400)
	send("zstd", typ, z.EncodeAll(make([]byte, 5000), nil), 400)
	send("snappy", typ, snappy.Encode(nil, payload(ts, prompb.TimeSeries{})), 400)
	for name, status := range map[string]int{"retry": 503, "reject": 400} {
		ts.Labels[0].Value = name
		send("snappy", typ, snappy.Encode(nil, payload(ts)), status)
	}
	if len(out) != 0 {
		t.Fatal("invalid batch forwarded")
	}
}
