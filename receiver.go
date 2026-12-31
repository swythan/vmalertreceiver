// Package vmalertreceiver receives scalar rule results from VictoriaMetrics vmalert.
package vmalertreceiver

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/receiver"
)

type Config struct {
	MaxPoints               int   `mapstructure:"max_points"`
	MaxLabelsPerSeries      int   `mapstructure:"max_labels_per_series"`
	MaxAttributes           int   `mapstructure:"max_attributes"`
	MaxAttributeBytes       int64 `mapstructure:"max_attribute_bytes"`
	confighttp.ServerConfig `mapstructure:",squash"`
}

// NewFactory registers the vmalert metrics receiver with a Collector build.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(component.MustNewType("vmalert"), func() component.Config {
		s := confighttp.NewDefaultServerConfig()
		s.NetAddr.Endpoint = "localhost:8428"
		s.MaxRequestBodySize = 32 << 20
		s.CompressionAlgorithms = []string{"zstd", "snappy"}
		return &Config{ServerConfig: s, MaxPoints: 100_000, MaxLabelsPerSeries: 128, MaxAttributes: 500_000, MaxAttributeBytes: 32 << 20}
	}, receiver.WithMetrics(create, component.StabilityLevelAlpha))
}

func (c *Config) Validate() error {
	if c.MaxRequestBodySize < 1024 || c.MaxRequestBodySize > 1<<30 {
		return errors.New("max_request_body_size must be between 1024 and 1073741824")
	}
	if c.MaxPoints <= 0 || c.MaxLabelsPerSeries <= 0 || c.MaxAttributes <= 0 || c.MaxAttributeBytes <= 0 {
		return errors.New("max_points, max_labels_per_series, max_attributes and max_attribute_bytes must be positive")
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
	cfg      Config
	set      receiver.Settings
	next     consumer.Metrics
	server   *http.Server
	endpoint string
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
	// Keep confighttp's wire limit. Decode here because its middleware maps
	// decoder failures to 400, which switches vmalert to Snappy permanently.
	s.CompressionAlgorithms = []string{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/write", i.write)
	ext := h.GetExtensions()
	srv, err := s.ToServer(ctx, ext, i.set.TelemetrySettings, mux)
	if err != nil {
		return err
	}
	ln, err := s.ToListenerWithOptions(ctx, confighttp.WithExtensions(ext))
	if err != nil {
		return err
	}
	i.endpoint = ln.Addr().String()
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

var errTooLarge = errors.New("remote write exceeds configured limits")

func readPayload(r *http.Request, encoding string, limit int64) ([]byte, error) {
	if r.ContentLength > limit {
		return nil, errTooLarge
	}
	if encoding == "snappy" {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		size, err := snappy.DecodedLen(b)
		if err != nil {
			return nil, err
		}
		if int64(size) > limit {
			return nil, errTooLarge
		}
		return snappy.Decode(nil, b)
	}
	dec, err := zstd.NewReader(r.Body, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(uint64(limit)))
	if err != nil {
		return nil, err
	}
	defer dec.Close()
	b, err := io.ReadAll(io.LimitReader(dec, limit+1))
	if int64(len(b)) > limit || errors.Is(err, zstd.ErrWindowSizeExceeded) || errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return nil, errTooLarge
	}
	return b, err
}

func (i *input) write(w http.ResponseWriter, r *http.Request) {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/x-protobuf" || (params["proto"] != "" && params["proto"] != "prometheus.WriteRequest") || strings.HasPrefix(r.Header.Get("X-Prometheus-Remote-Write-Version"), "2") {
		http.Error(w, "expected vmalert or Prometheus v1 protobuf", 415)
		return
	}
	encoding := r.Header.Get("Content-Encoding")
	if !slices.Contains(i.cfg.CompressionAlgorithms, encoding) {
		http.Error(w, "unsupported remote write encoding", http.StatusUnsupportedMediaType)
		return
	}
	b, err := readPayload(r, encoding, i.cfg.MaxRequestBodySize)
	if err != nil {
		var sizeErr *http.MaxBytesError
		if errors.As(err, &sizeErr) || errors.Is(err, errTooLarge) {
			http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "invalid compressed request", http.StatusBadRequest)
		return
	}
	var wr prompb.WriteRequest
	if err := wr.Unmarshal(b); err != nil {
		http.Error(w, "invalid WriteRequest", http.StatusBadRequest)
		return
	}
	md, err := translate(&wr, &i.cfg)
	if err != nil {
		status := http.StatusUnprocessableEntity
		if errors.Is(err, errTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		http.Error(w, err.Error(), status)
		return
	}
	if md.DataPointCount() > 0 {
		if err := i.next.ConsumeMetrics(r.Context(), md); err != nil {
			status := http.StatusServiceUnavailable
			if consumererror.IsPermanent(err) {
				status = http.StatusUnprocessableEntity
			}
			http.Error(w, "metrics rejected by pipeline", status)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}
