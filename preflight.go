package vmalertreceiver

import (
	"errors"
	"math"
	"unicode/utf8"

	"github.com/prometheus/prometheus/prompb"
)

const nanosPerMillisecond = 1_000_000

// preflight checks the whole batch before allocating OTLP points. A replay
// repeats each series' labels on every point, even when the input is small.
func preflight(writeReq *prompb.WriteRequest, cfg *Config) (map[string]int, error) {
	pointsLeft := cfg.MaxPoints
	labels := labelBudget{
		attributesLeft: cfg.MaxAttributes,
		bytesLeft:      cfg.MaxAttributeBytes,
		seen:           make(map[string]struct{}),
	}
	counts := make(map[string]int)

	for j := range writeReq.Timeseries {
		series := &writeReq.Timeseries[j]
		if len(series.Histograms) > 0 || len(series.Exemplars) > 0 {
			return nil, errors.New("only scalar vmalert results are supported")
		}
		sampleCount := len(series.Samples)
		if sampleCount > pointsLeft || len(series.Labels) > cfg.MaxLabelsPerSeries {
			return nil, errTooLarge
		}
		pointsLeft -= sampleCount

		name, err := labels.check(series.Labels, sampleCount)
		if err != nil {
			return nil, err
		}

		for _, sample := range series.Samples {
			if sample.Timestamp < 0 || sample.Timestamp > math.MaxUint64/nanosPerMillisecond {
				return nil, errors.New("timestamp outside OTLP range")
			}
		}

		if sampleCount > 0 {
			counts[name] += sampleCount
		}
	}
	return counts, nil
}

// Attribute limits apply across the batch. Duplicate names are checked per series.
type labelBudget struct {
	attributesLeft int
	bytesLeft      int64
	seen           map[string]struct{}
}

func (budget *labelBudget) check(labels []prompb.Label, sampleCount int) (string, error) {
	clear(budget.seen)
	name := ""
	for _, label := range labels {
		if label.Name == "" || !utf8.ValidString(label.Name) || !utf8.ValidString(label.Value) {
			return "", errors.New("invalid label")
		}
		if _, ok := budget.seen[label.Name]; ok {
			return "", errors.New("duplicate label")
		}
		budget.seen[label.Name] = struct{}{}

		if label.Name == "__name__" {
			name = label.Value
			continue
		}

		// Check the quotient first so multiplication cannot overflow.
		width := int64(len(label.Name)) + int64(len(label.Value))
		if sampleCount > budget.attributesLeft || int64(sampleCount) > budget.bytesLeft/width {
			return "", errTooLarge
		}
		budget.attributesLeft -= sampleCount
		budget.bytesLeft -= int64(sampleCount) * width
	}
	if name == "" {
		return "", errors.New("missing metric name")
	}

	return name, nil
}
