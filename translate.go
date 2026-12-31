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

// translate validates the whole batch before it can reach the pipeline.
func translate(wr *prompb.WriteRequest) (pmetric.Metrics, error) {
	md := pmetric.NewMetrics()
	scope := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	scope.Scope().SetName("vmalertreceiver")
	gauges := make(map[string]pmetric.NumberDataPointSlice)
	for j := range wr.Timeseries {
		ts := &wr.Timeseries[j]
		if len(ts.Histograms) > 0 || len(ts.Exemplars) > 0 {
			return md, errors.New("only scalar vmalert results are supported")
		}
		labels := make(map[string]string, len(ts.Labels))
		for _, l := range ts.Labels {
			if l.Name == "" || !utf8.ValidString(l.Name) || !utf8.ValidString(l.Value) {
				return md, errors.New("invalid label")
			}
			if _, ok := labels[l.Name]; ok {
				return md, errors.New("duplicate label")
			}
			labels[l.Name] = l.Value
		}
		name := labels["__name__"]
		if name == "" {
			return md, errors.New("missing metric name")
		}
		delete(labels, "__name__")
		if len(ts.Samples) == 0 {
			continue
		}
		points, ok := gauges[name]
		if !ok {
			m := scope.Metrics().AppendEmpty()
			m.SetName(name)
			points = m.SetEmptyGauge().DataPoints()
			gauges[name] = points
		}
		for _, sample := range ts.Samples {
			if sample.Timestamp < 0 || sample.Timestamp > math.MaxUint64/1000000 {
				return md, errors.New("timestamp outside OTLP range")
			}
			p := points.AppendEmpty()
			p.SetTimestamp(pcommon.Timestamp(uint64(sample.Timestamp) * 1000000))
			if value.IsStaleNaN(sample.Value) {
				p.SetFlags(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true))
			} else {
				p.SetDoubleValue(sample.Value)
			}
			for k, v := range labels {
				p.Attributes().PutStr(k, v)
			}
		}
	}
	return md, nil
}
