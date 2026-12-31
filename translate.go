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
func preflight(wr *prompb.WriteRequest, cfg *Config) (map[string]int, error) {
	points, attributes, bytesLeft := cfg.MaxPoints, cfg.MaxAttributes, cfg.MaxAttributeBytes
	counts := make(map[string]int)
	seen := make(map[string]struct{})
	for j := range wr.Timeseries {
		ts := &wr.Timeseries[j]
		if len(ts.Histograms) > 0 || len(ts.Exemplars) > 0 {
			return nil, errors.New("only scalar vmalert results are supported")
		}
		n := len(ts.Samples)
		if n > points || len(ts.Labels) > cfg.MaxLabelsPerSeries {
			return nil, errTooLarge
		}
		points -= n
		clear(seen)
		name := ""
		for _, l := range ts.Labels {
			if l.Name == "" || !utf8.ValidString(l.Name) || !utf8.ValidString(l.Value) {
				return nil, errors.New("invalid label")
			}
			if _, ok := seen[l.Name]; ok {
				return nil, errors.New("duplicate label")
			}
			seen[l.Name] = struct{}{}
			if l.Name == "__name__" {
				name = l.Value
				continue
			}
			// Check the quotient first so multiplication cannot overflow.
			width := int64(len(l.Name)) + int64(len(l.Value))
			if n > attributes || int64(n) > bytesLeft/width {
				return nil, errTooLarge
			}
			attributes -= n
			bytesLeft -= int64(n) * width
		}
		if name == "" {
			return nil, errors.New("missing metric name")
		}
		for _, sample := range ts.Samples {
			if sample.Timestamp < 0 || sample.Timestamp > math.MaxUint64/1000000 {
				return nil, errors.New("timestamp outside OTLP range")
			}
		}
		if n > 0 {
			counts[name] += n
		}
	}
	return counts, nil
}

func translate(wr *prompb.WriteRequest, cfg *Config) (pmetric.Metrics, error) {
	counts, err := preflight(wr, cfg)
	if err != nil {
		return pmetric.Metrics{}, err
	}
	md := pmetric.NewMetrics()
	scope := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	scope.Scope().SetName("vmalertreceiver")
	scope.Metrics().EnsureCapacity(len(counts))
	gauges := make(map[string]pmetric.NumberDataPointSlice, len(counts))
	for j := range wr.Timeseries {
		ts := &wr.Timeseries[j]
		if len(ts.Samples) == 0 {
			continue
		}
		var name string
		for _, l := range ts.Labels {
			if l.Name == "__name__" {
				name = l.Value
				break
			}
		}
		points, ok := gauges[name]
		if !ok {
			m := scope.Metrics().AppendEmpty()
			m.SetName(name)
			points = m.SetEmptyGauge().DataPoints()
			points.EnsureCapacity(counts[name])
			gauges[name] = points
		}
		var first pcommon.Map
		for idx, sample := range ts.Samples {
			p := points.AppendEmpty()
			p.SetTimestamp(pcommon.Timestamp(uint64(sample.Timestamp) * 1000000))
			if value.IsStaleNaN(sample.Value) {
				p.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))
			} else {
				p.SetDoubleValue(sample.Value)
			}
			attrs := p.Attributes()
			if idx > 0 {
				first.CopyTo(attrs)
				continue
			}
			first = attrs
			attrs.EnsureCapacity(len(ts.Labels) - 1)
			for _, l := range ts.Labels {
				if l.Name != "__name__" {
					attrs.PutStr(l.Name, l.Value)
				}
			}
		}
	}
	return md, nil
}
