// Package vmalertreceiver receives scalar rule results from VictoriaMetrics vmalert.
package vmalertreceiver

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/receiver"
)

type Config struct {
	confighttp.ServerConfig `mapstructure:",squash"`
}

// NewFactory registers the vmalert metrics receiver with a Collector build.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(component.MustNewType("vmalert"), func() component.Config {
		s := confighttp.NewDefaultServerConfig()
		s.NetAddr.Endpoint = "localhost:8428"
		s.MaxRequestBodySize = 32 << 20
		s.CompressionAlgorithms = []string{"zstd", "snappy"}
		return &Config{s}
	}, receiver.WithMetrics(create, component.StabilityLevelAlpha))
}

func (c *Config) Validate() error {
	if c.MaxRequestBodySize < 1024 || c.MaxRequestBodySize > 1<<30 {
		return errors.New("max_request_body_size must be between 1024 and 1073741824")
	}
	if len(c.CompressionAlgorithms) == 0 {
		return errors.New("at least one encoding is required")
	}
	for _, v := range c.CompressionAlgorithms {
		if v != "zstd" && v != "snappy" {
			return errors.New("only zstd and snappy are supported")
		}
	}
	return nil
}

type input struct {
	cfg    Config
	set    receiver.Settings
	next   consumer.Metrics
	server *http.Server
}

func create(_ context.Context, set receiver.Settings, c component.Config, next consumer.Metrics) (receiver.Metrics, error) {
	cfg := c.(*Config)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &input{cfg: *cfg, set: set, next: next}, nil
}

func (i *input) Start(ctx context.Context, h component.Host) error {
	s := i.cfg.ServerConfig
	// confighttp bounds the wire and decoded bodies. Remote write uses
	// Snappy blocks, whereas the default HTTP Snappy decoder expects frames.
	var opts []confighttp.ToServerOption
	if slices.Contains(s.CompressionAlgorithms, "snappy") {
		opts = append(opts, confighttp.WithDecoder("snappy", blockDecoder(s.MaxRequestBodySize)))
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/write", i.write)
	ext := h.GetExtensions()
	srv, err := s.ToServer(ctx, ext, i.set.TelemetrySettings, mux, opts...)
	if err != nil {
		return err
	}
	ln, err := s.ToListenerWithOptions(ctx, confighttp.WithExtensions(ext))
	if err != nil {
		return err
	}
	i.server = srv
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			componentstatus.ReportStatus(h, componentstatus.NewFatalErrorEvent(err))
		}
	}()
	return nil
}

func (i *input) Shutdown(ctx context.Context) error {
	if i.server == nil {
		return nil
	}
	return i.server.Shutdown(ctx)
}

func blockDecoder(limit int64) func(io.ReadCloser) (io.ReadCloser, error) {
	return func(body io.ReadCloser) (io.ReadCloser, error) {
		b, err := io.ReadAll(body)
		if err != nil {
			return nil, err
		}
		size, err := snappy.DecodedLen(b)
		if err != nil || int64(size) > limit {
			return nil, errors.New("invalid or oversized Snappy block")
		}
		raw, err := snappy.Decode(nil, b)
		if err != nil {
			return nil, err
		}
		return io.NopCloser(bytes.NewReader(raw)), nil
	}
}

func (i *input) write(w http.ResponseWriter, r *http.Request) {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/x-protobuf" || (params["proto"] != "" && params["proto"] != "prometheus.WriteRequest") || strings.HasPrefix(r.Header.Get("X-Prometheus-Remote-Write-Version"), "2") {
		http.Error(w, "expected vmalert or Prometheus v1 protobuf", 415)
		return
	}
	b, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "invalid or oversized request", 400)
		return
	}
	var wr prompb.WriteRequest
	if err := wr.Unmarshal(b); err != nil {
		http.Error(w, "invalid WriteRequest", 400)
		return
	}
	md, err := translate(&wr)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if md.DataPointCount() > 0 {
		if err := i.next.ConsumeMetrics(r.Context(), md); err != nil {
			status := http.StatusServiceUnavailable
			if consumererror.IsPermanent(err) {
				status = http.StatusBadRequest
			}
			http.Error(w, "metrics rejected by pipeline", status)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}
