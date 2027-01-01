package vmalertreceiver

import (
	"fmt"
	"math"
	"testing"

	"github.com/prometheus/prometheus/prompb"
)

func TestRuleSeries(t *testing.T) {
	series := func(name string) prompb.TimeSeries {
		return prompb.TimeSeries{
			Labels:  []prompb.Label{{Name: "__name__", Value: name}},
			Samples: []prompb.Sample{{Timestamp: 1000, Value: 1}},
		}
	}
	highCPU, lowDisk := series("ALERTS"), series("ALERTS")
	highCPU.Labels = append(highCPU.Labels, prompb.Label{Name: "alertname", Value: "HighCPU"})
	lowDisk.Labels = append(lowDisk.Labels, prompb.Label{Name: "alertname", Value: "LowDisk"})
	metrics, err := translate(&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{
		highCPU, lowDisk, series("ALERTS_FOR_STATE"), series("total"),
	}}, NewFactory().CreateDefaultConfig().(*Config))
	if err != nil {
		t.Fatal(err)
	}
	scopeMetrics := metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	if scopeMetrics.Len() != 3 ||
		scopeMetrics.At(0).Gauge().DataPoints().Len() != 2 ||
		scopeMetrics.At(2).Gauge().DataPoints().At(0).Attributes().Len() != 0 {
		t.Fatal("expected two alert points, a state metric and an unlabeled gauge")
	}

	for name, mutate := range map[string]func(*prompb.TimeSeries){
		"duplicate": func(s *prompb.TimeSeries) { s.Labels = append(s.Labels, s.Labels[0]) },
		"empty":     func(s *prompb.TimeSeries) { s.Labels[0].Value = "" },
		"negative":  func(s *prompb.TimeSeries) { s.Samples[0].Timestamp = -1 },
		"overflow":  func(s *prompb.TimeSeries) { s.Samples[0].Timestamp = math.MaxInt64 },
		"histogram": func(s *prompb.TimeSeries) { s.Histograms = []prompb.Histogram{{}} },
		"exemplar":  func(s *prompb.TimeSeries) { s.Exemplars = []prompb.Exemplar{{}} },
	} {
		t.Run(name, func(t *testing.T) {
			s := series("test")
			mutate(&s)
			if _, err := translate(&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{s}}, NewFactory().CreateDefaultConfig().(*Config)); err == nil {
				t.Fatal("expected rejection")
			}
		})
	}
}

func TestExpansionBudget(t *testing.T) {
	series := prompb.TimeSeries{
		Labels:  []prompb.Label{{Name: "__name__", Value: "rule"}, {Name: "a", Value: "bc"}, {Name: "x", Value: "y"}},
		Samples: []prompb.Sample{{Timestamp: 1}, {Timestamp: 2}},
	}
	writeReq := &prompb.WriteRequest{Timeseries: []prompb.TimeSeries{series, series}}
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	cfg.MaxPoints, cfg.MaxLabelsPerSeries, cfg.MaxAttributes, cfg.MaxAttributeBytes = 4, 3, 8, 20
	metrics, err := translate(writeReq, cfg)
	if err != nil || metrics.DataPointCount() != 4 {
		t.Fatalf("at limits: %v", err)
	}
	points := metrics.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints()
	points.At(0).Attributes().PutStr("a", "changed")
	if v, ok := points.At(1).Attributes().Get("a"); !ok || v.Str() != "bc" {
		t.Fatal("replayed points must have independent copies of their labels")
	}
	for name, lower := range map[string]func(*Config){
		"points":     func(c *Config) { c.MaxPoints-- },
		"labels":     func(c *Config) { c.MaxLabelsPerSeries-- },
		"attributes": func(c *Config) { c.MaxAttributes-- },
		"bytes":      func(c *Config) { c.MaxAttributeBytes-- },
	} {
		t.Run(name, func(t *testing.T) {
			c := *cfg
			lower(&c)
			if _, err := translate(writeReq, &c); err != errTooLarge {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func replayBatch() *prompb.WriteRequest {
	series := prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "rule"}}, Samples: make([]prompb.Sample, 1000)}
	for j := range 100 {
		series.Labels = append(series.Labels, prompb.Label{Name: fmt.Sprintf("label%d", j), Value: "test"})
	}
	return &prompb.WriteRequest{Timeseries: []prompb.TimeSeries{series}}
}

func TestLargeReplay(t *testing.T) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	cfg.MaxAttributes = 99999
	if _, err := translate(replayBatch(), cfg); err != errTooLarge {
		t.Fatalf("got %v", err)
	}
}

func BenchmarkReplay(b *testing.B) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	writeReq := replayBatch()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := translate(writeReq, cfg); err != nil {
			b.Fatal(err)
		}
	}
}
