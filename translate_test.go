package vmalertreceiver

import (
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
	a, b := series("ALERTS"), series("ALERTS")
	a.Labels = append(a.Labels, prompb.Label{Name: "alertname", Value: "HighCPU"})
	b.Labels = append(b.Labels, prompb.Label{Name: "alertname", Value: "LowDisk"})
	md, err := translate(&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{a, b, series("ALERTS_FOR_STATE"), series("total")}})
	if err != nil {
		t.Fatal(err)
	}
	ms := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
	if ms.Len() != 3 || ms.At(0).Gauge().DataPoints().Len() != 2 || ms.At(2).Gauge().DataPoints().At(0).Attributes().Len() != 0 {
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
			if _, err := translate(&prompb.WriteRequest{Timeseries: []prompb.TimeSeries{s}}); err == nil {
				t.Fatal("expected rejection")
			}
		})
	}
}
