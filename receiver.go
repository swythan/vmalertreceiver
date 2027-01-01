// Package vmalertreceiver receives scalar rule results from VictoriaMetrics vmalert.
package vmalertreceiver

import (
	"context"
	"errors"
	"net/http"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// NewFactory registers the vmalert metrics receiver with a Collector build.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		component.MustNewType("vmalert"),
		defaultConfig,
		receiver.WithMetrics(create, component.StabilityLevelAlpha),
	)
}

type input struct {
	inFlight chan struct{}
	cfg      Config
	set      receiver.Settings
	next     consumer.Metrics
	server   *http.Server
	endpoint string
	report   *receiverhelper.ObsReport
	rejected metric.Int64Counter
}

func create(_ context.Context, set receiver.Settings, c component.Config, next consumer.Metrics) (receiver.Metrics, error) {
	cfg := c.(*Config)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	report, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             set.ID,
		Transport:              "http",
		ReceiverCreateSettings: set,
	})
	if err != nil {
		return nil, err
	}

	rejected, err := set.MeterProvider.Meter("github.com/swythan/vmalertreceiver").Int64Counter(
		"otelcol_receiver_vmalert_rejected_requests",
		metric.WithDescription("Remote write requests rejected before delivery to the metrics pipeline."))
	if err != nil {
		return nil, err
	}

	return &input{
		cfg:      *cfg,
		set:      set,
		next:     next,
		report:   report,
		rejected: rejected,
		inFlight: make(chan struct{}, cfg.MaxConcurrentRequests),
	}, nil
}

func (in *input) Start(ctx context.Context, host component.Host) error {
	serverCfg := in.cfg.ServerConfig
	// Keep confighttp's wire limit. Decode here because its middleware maps
	// decoder failures to 400, which switches vmalert to Snappy permanently.
	serverCfg.CompressionAlgorithms = []string{}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/write", in.write)

	ext := host.GetExtensions()
	srv, err := serverCfg.ToServer(ctx, ext, in.set.TelemetrySettings, mux)
	if err != nil {
		return err
	}

	listener, err := serverCfg.ToListenerWithOptions(ctx, confighttp.WithExtensions(ext))
	if err != nil {
		return err
	}

	in.endpoint = listener.Addr().String()
	in.server = srv

	go func() {
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			componentstatus.ReportStatus(host, componentstatus.NewFatalErrorEvent(err))
		}
	}()
	return nil
}

func (in *input) Shutdown(ctx context.Context) error {
	if in.server == nil {
		return nil
	}
	return in.server.Shutdown(ctx)
}

func (in *input) write(w http.ResponseWriter, r *http.Request) {
	ctx := in.report.StartMetricsOp(r.Context())

	// Bound live batches through synchronous consumption. Waiting here would
	// leave senders holding connections and compressed request bodies open.
	select {
	case in.inFlight <- struct{}{}:
		defer func() { <-in.inFlight }()
	default:
		// Otherwise net/http may drain an unfinished HTTP/1 upload before
		// flushing the 503. HTTP/2 handles requests on independent streams.
		if r.ProtoMajor == 1 {
			w.Header().Set("Connection", "close")
		}
		in.reject(ctx, w, http.StatusServiceUnavailable, "receiver at capacity")
		return
	}

	writeReq, failure := decodeRequest(r, &in.cfg)
	if failure != nil {
		in.reject(ctx, w, failure.status, failure.message)
		return
	}

	metrics, err := translate(writeReq, &in.cfg)
	if err != nil {
		status := http.StatusUnprocessableEntity
		if errors.Is(err, errTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		in.reject(ctx, w, status, err.Error())
		return
	}

	in.deliver(ctx, w, metrics)
}

// Before translation there is no reliable OTLP point count. Record one
// rejection per request without decoding again or inventing a point count.
func (in *input) reject(ctx context.Context, w http.ResponseWriter, status int, message string) {
	reason := "invalid"
	switch status {
	case http.StatusRequestEntityTooLarge:
		reason = "limit"
	case http.StatusUnsupportedMediaType:
		reason = "unsupported"
	case http.StatusServiceUnavailable:
		reason = "overloaded"
	}

	in.rejected.Add(ctx, 1, metric.WithAttributes(
		attribute.String("receiver", in.set.ID.String()),
		attribute.String("reason", reason),
	))
	in.report.EndMetricsOp(ctx, "protobuf", 0, errors.New(message))
	http.Error(w, message, status)
}

func (in *input) deliver(ctx context.Context, w http.ResponseWriter, metrics pmetric.Metrics) {
	var err error
	points := metrics.DataPointCount()
	if points > 0 {
		err = in.next.ConsumeMetrics(ctx, metrics)
	}
	in.report.EndMetricsOp(ctx, "protobuf", points, err)

	if err != nil {
		status := http.StatusServiceUnavailable
		if consumererror.IsPermanent(err) {
			status = http.StatusUnprocessableEntity
		}
		http.Error(w, "metrics rejected by pipeline", status)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
