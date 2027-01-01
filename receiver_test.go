package vmalertreceiver

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net/http"
	"slices"
	"strings"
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

func TestConfig(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"points":      func(c *Config) { c.MaxPoints = 0 },
		"labels":      func(c *Config) { c.MaxLabelsPerSeries = -1 },
		"attributes":  func(c *Config) { c.MaxAttributes = 0 },
		"bytes":       func(c *Config) { c.MaxAttributeBytes = -1 },
		"body":        func(c *Config) { c.MaxRequestBodySize = 1 },
		"empty":       func(c *Config) { c.CompressionAlgorithms = nil },
		"unsupported": func(c *Config) { c.CompressionAlgorithms = []string{"gzip"} },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := NewFactory().CreateDefaultConfig().(*Config)
			change(cfg)
			if cfg.Validate() == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
}

func TestHTTP(t *testing.T) {
	for _, enc := range [][]string{{"zstd", "snappy"}, {"zstd"}, {"snappy"}} {
		t.Run(strings.Join(enc, "_"), func(t *testing.T) { testHTTP(t, enc) })
	}
}

func testHTTP(t *testing.T, encodings []string) {
	f := NewFactory()
	cfg := f.CreateDefaultConfig().(*Config)
	cfg.NetAddr.Endpoint = "127.0.0.1:0"
	cfg.CompressionAlgorithms = encodings
	cfg.MaxPoints = 3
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
	defer func() {
		if err := rc.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	client := http.Client{Timeout: 5 * time.Second}
	send := func(enc, typ string, data []byte, want int) {
		t.Helper()
		req, err := http.NewRequest("POST", "http://"+rc.(*input).endpoint+"/api/v1/write", bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", typ)
		req.Header.Set("Content-Encoding", enc)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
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
	defer func() {
		if err := z.Close(); err != nil {
			t.Error(err)
		}
	}()
	raw := payload(ts)
	for enc, data := range map[string][]byte{"zstd": z.EncodeAll(raw, nil), "snappy": snappy.Encode(nil, raw)} {
		if !slices.Contains(encodings, enc) {
			send(enc, typ, data, 415)
			continue
		}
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
	for _, enc := range encodings {
		encode := func(b []byte) []byte {
			if enc == "snappy" {
				return snappy.Encode(nil, b)
			}
			return z.EncodeAll(b, nil)
		}
		send(enc, typ+";proto=io.prometheus.write.v2.Request", encode(raw), 415)
		send(enc, typ, []byte{255}, 400)
		send(enc, typ, encode([]byte{255}), 400)
		send(enc, typ, encode(make([]byte, 5000)), 413)
		send(enc, typ, make([]byte, 5000), 413)
		send(enc, typ, encode(payload(ts, prompb.TimeSeries{})), 422)
		send(enc, typ, encode(payload(ts, ts)), 413)
		for name, status := range map[string]int{"retry": 503, "reject": 422} {
			ts.Labels[0].Value = name
			send(enc, typ, encode(payload(ts)), status)
		}
		ts.Labels[0].Value = "job:rate5m"
		send(enc, typ, encode(raw), 204)
		select {
		case <-out:
		default:
			t.Fatal("valid request after rejection was lost")
		}
	}
	if len(out) != 0 {
		t.Fatal("invalid batch forwarded")
	}
}
