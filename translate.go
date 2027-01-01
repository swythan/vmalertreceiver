package vmalertreceiver

import (
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

func translate(writeReq *prompb.WriteRequest, cfg *Config) (pmetric.Metrics, error) {
	counts, err := preflight(writeReq, cfg)
	if err != nil {
		return pmetric.Metrics{}, err
	}

	metrics := pmetric.NewMetrics()
	scope := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	scope.Scope().SetName("vmalertreceiver")
	scope.Metrics().EnsureCapacity(len(counts))

	gauges := make(map[string]pmetric.NumberDataPointSlice, len(counts))
	for j := range writeReq.Timeseries {
		series := &writeReq.Timeseries[j]
		if len(series.Samples) == 0 {
			continue
		}

		name := metricName(series.Labels)
		points, ok := gauges[name]
		if !ok {
			metric := scope.Metrics().AppendEmpty()
			metric.SetName(name)
			points = metric.SetEmptyGauge().DataPoints()
			points.EnsureCapacity(counts[name])
			gauges[name] = points
		}

		appendSeries(points, series)
	}
	return metrics, nil
}

// Preflight has already checked that each series has a name.
func metricName(labels []prompb.Label) string {
	for _, label := range labels {
		if label.Name == "__name__" {
			return label.Value
		}
	}
	return ""
}

func appendSeries(points pmetric.NumberDataPointSlice, series *prompb.TimeSeries) {
	var first pcommon.Map
	for idx, sample := range series.Samples {
		point := points.AppendEmpty()
		point.SetTimestamp(pcommon.Timestamp(uint64(sample.Timestamp) * nanosPerMillisecond))
		if value.IsStaleNaN(sample.Value) {
			point.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))
		} else {
			point.SetDoubleValue(sample.Value)
		}

		// Build labels once per series. Each point needs its own mutable copy.
		if idx == 0 {
			first = point.Attributes()
			copyLabels(first, series.Labels)
		} else {
			first.CopyTo(point.Attributes())
		}
	}
}

func copyLabels(attrs pcommon.Map, labels []prompb.Label) {
	attrs.EnsureCapacity(len(labels) - 1)
	for _, label := range labels {
		if label.Name != "__name__" {
			attrs.PutStr(label.Name, label.Value)
		}
	}
}
