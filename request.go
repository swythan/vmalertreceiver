package vmalertreceiver

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strings"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/prompb"
)

var errTooLarge = errors.New("remote write exceeds configured limits")

type rejection struct {
	status  int
	message string
}

func isRemoteWriteV1(header http.Header) bool {
	media, params, err := mime.ParseMediaType(header.Get("Content-Type"))
	if err != nil || media != "application/x-protobuf" {
		return false
	}
	if proto := params["proto"]; proto != "" && proto != "prometheus.WriteRequest" {
		return false
	}
	return !strings.HasPrefix(header.Get("X-Prometheus-Remote-Write-Version"), "2")
}

func decodeRequest(r *http.Request, cfg *Config) (*prompb.WriteRequest, *rejection) {
	if !isRemoteWriteV1(r.Header) {
		return nil, &rejection{http.StatusUnsupportedMediaType, "expected vmalert or Prometheus v1 protobuf"}
	}

	encoding := r.Header.Get("Content-Encoding")
	if !slices.Contains(cfg.CompressionAlgorithms, encoding) {
		return nil, &rejection{http.StatusUnsupportedMediaType, "unsupported remote write encoding"}
	}

	payload, err := readPayload(r, encoding, cfg.MaxRequestBodySize)
	if err != nil {
		var sizeErr *http.MaxBytesError
		if errors.As(err, &sizeErr) || errors.Is(err, errTooLarge) {
			return nil, &rejection{http.StatusRequestEntityTooLarge, "request too large"}
		}
		return nil, &rejection{http.StatusBadRequest, "invalid compressed request"}
	}

	var writeReq prompb.WriteRequest
	if err := writeReq.Unmarshal(payload); err != nil {
		return nil, &rejection{http.StatusBadRequest, "invalid WriteRequest"}
	}
	return &writeReq, nil
}

func readPayload(r *http.Request, encoding string, limit int64) ([]byte, error) {
	if r.ContentLength > limit {
		return nil, errTooLarge
	}
	if encoding == "snappy" {
		return readSnappy(r.Body, limit)
	}
	return readZstd(r.Body, limit)
}

func readSnappy(body io.Reader, limit int64) ([]byte, error) {
	payload, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	size, err := snappy.DecodedLen(payload)
	if err != nil {
		return nil, err
	}
	if int64(size) > limit {
		return nil, errTooLarge
	}
	return snappy.Decode(nil, payload)
}

func readZstd(body io.Reader, limit int64) ([]byte, error) {
	decoder, err := zstd.NewReader(body, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(uint64(limit)))
	if err != nil {
		return nil, err
	}
	defer decoder.Close()
	payload, err := io.ReadAll(io.LimitReader(decoder, limit+1))
	if int64(len(payload)) > limit ||
		errors.Is(err, zstd.ErrWindowSizeExceeded) ||
		errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return nil, errTooLarge
	}
	return payload, err
}
