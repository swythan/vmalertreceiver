package vmalertreceiver

import (
	"errors"
	"math"
	"unicode/utf8"

	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// preflight checks the whole batch before allocating OTLP points. A replay
// repeats each series' labels on every point, even when the input is small.
func preflight(writeReq *prompb.WriteRequest, cfg *Config) (map[string]int, error) {
	points, attributes, bytesLeft := cfg.MaxPoints, cfg.MaxAttributes, cfg.MaxAttributeBytes
	counts := make(map[string]int)
	seen := make(map[string]struct{})
	for j := range writeReq.Timeseries {
		series := &writeReq.Timeseries[j]
		if len(series.Histograms) > 0 || len(series.Exemplars) > 0 {
			return nil, errors.New("only scalar vmalert results are supported")
		}
		sampleCount := len(series.Samples)
		if sampleCount > points || len(series.Labels) > cfg.MaxLabelsPerSeries {
			return nil, errTooLarge
		}
		points -= sampleCount
		clear(seen)
		name := ""
		for _, label := range series.Labels {
			if label.Name == "" || !utf8.ValidString(label.Name) || !utf8.ValidString(label.Value) {
				return nil, errors.New("invalid label")
			}
			if _, ok := seen[label.Name]; ok {
				return nil, errors.New("duplicate label")
			}
			seen[label.Name] = struct{}{}
			if label.Name == "__name__" {
				name = label.Value
				continue
			}
			// Check the quotient first so multiplication cannot overflow.
			width := int64(len(label.Name)) + int64(len(label.Value))
			if sampleCount > attributes || int64(sampleCount) > bytesLeft/width {
				return nil, errTooLarge
			}
			attributes -= sampleCount
			bytesLeft -= int64(sampleCount) * width
		}
		if name == "" {
			return nil, errors.New("missing metric name")
		}
		for _, sample := range series.Samples {
			if sample.Timestamp < 0 || sample.Timestamp > math.MaxUint64/1000000 {
				return nil, errors.New("timestamp outside OTLP range")
			}
		}
		if sampleCount > 0 {
			counts[name] += sampleCount
		}
	}
	return counts, nil
}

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
		var name string
		for _, label := range series.Labels {
			if label.Name == "__name__" {
				name = label.Value
				break
			}
		}
		points, ok := gauges[name]
		if !ok {
			metric := scope.Metrics().AppendEmpty()
			metric.SetName(name)
			points = metric.SetEmptyGauge().DataPoints()
			points.EnsureCapacity(counts[name])
			gauges[name] = points
		}
		var first pcommon.Map
		for idx, sample := range series.Samples {
			point := points.AppendEmpty()
			point.SetTimestamp(pcommon.Timestamp(uint64(sample.Timestamp) * 1000000))
			if value.IsStaleNaN(sample.Value) {
				point.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))
			} else {
				point.SetDoubleValue(sample.Value)
			}
			attrs := point.Attributes()
			if idx > 0 {
				first.CopyTo(attrs)
				continue
			}
			first = attrs
			attrs.EnsureCapacity(len(series.Labels) - 1)
			for _, label := range series.Labels {
				if label.Name != "__name__" {
					attrs.PutStr(label.Name, label.Value)
				}
			}
		}
	}
	return metrics, nil
}
