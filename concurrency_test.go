package vmalertreceiver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func singleSlot(t *testing.T, consume func(context.Context, pmetric.Metrics) error) (*input, []byte) {
	t.Helper()
	factory := NewFactory()
	cfg := factory.CreateDefaultConfig().(*Config)
	cfg.NetAddr.Endpoint = "127.0.0.1:0"
	cfg.MaxConcurrentRequests = 1
	next, err := consumer.NewMetrics(consume)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := factory.CreateMetrics(t.Context(), receivertest.NewNopSettings(factory.Type()), cfg, next)
	if err != nil {
		t.Fatal(err)
	}
	writeReq := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
		Labels:  []prompb.Label{{Name: "__name__", Value: "probe"}},
		Samples: []prompb.Sample{{Value: 1}},
	}}}
	body, err := writeReq.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return rc.(*input), snappy.Encode(nil, body)
}

func request(ctx context.Context, endpoint string, body io.Reader) *http.Request {
	r, err := http.NewRequestWithContext(ctx, "POST", endpoint+"/api/v1/write", body)
	if err != nil {
		panic(err)
	}
	r.Header.Set("Content-Type", "application/x-protobuf")
	r.Header.Set("Content-Encoding", "snappy")
	return r
}

func TestConcurrentLimit(t *testing.T) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	if cfg.MaxConcurrentRequests != 4 {
		t.Fatal("unexpected default")
	}
	for _, limit := range []int{-1, 0, 1025} {
		cfg.MaxConcurrentRequests = limit
		if cfg.Validate() == nil {
			t.Fatalf("accepted %d slots", limit)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	calls := 0
	in, raw := singleSlot(t, func(ctx context.Context, _ pmetric.Metrics) error {
		calls++
		switch calls {
		case 1:
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		case 2:
			return errors.New("retry")
		}
		return nil
	})
	send := func(ctx context.Context, body io.Reader) int {
		w := httptest.NewRecorder()
		in.write(w, request(ctx, "http://localhost", body))
		return w.Code
	}
	result := make(chan int, 1)
	go func() { result <- send(ctx, bytes.NewReader(raw)) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not start")
	}
	body := bytes.NewReader(raw)
	go func() { result <- send(t.Context(), body) }()
	select {
	case status := <-result:
		if status != 503 || body.Len() != len(raw) {
			t.Fatalf("overload: status %d, %d bytes left", status, body.Len())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("saturated receiver queued the write")
	}
	cancel()
	if status := <-result; status != 503 {
		t.Fatalf("cancel: %d", status)
	}
	for _, tc := range []struct {
		body []byte
		want int
	}{{[]byte{255}, 400}, {raw, 503}, {raw, 204}, {raw, 204}} {
		if status := send(t.Context(), bytes.NewReader(tc.body)); status != tc.want {
			t.Fatalf("got %d want %d", status, tc.want)
		}
	}
	if calls != 4 || len(in.inFlight) != 0 {
		t.Fatalf("calls=%d active=%d", calls, len(in.inFlight))
	}
}

func TestOverloadBeforeUploadCompletes(t *testing.T) {
	in, body := singleSlot(t, func(context.Context, pmetric.Metrics) error {
		return errors.New("unexpected delivery")
	})
	if err := in.Start(t.Context(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := in.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	in.inFlight <- struct{}{}
	defer func() { <-in.inFlight }()

	// Leave the connection open without sending the remaining bytes. A live
	// HTTP/1 server can drain a small body before flushing response headers.
	conn, err := net.DialTimeout("tcp", in.endpoint, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	req := request(t.Context(), "http://"+in.endpoint, bytes.NewReader(body))
	if _, err := fmt.Fprintf(conn,
		"POST %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/x-protobuf\r\nContent-Encoding: snappy\r\nContent-Length: %d\r\n\r\n%s",
		req.URL.Path, req.Host, len(body), body[:1]); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		t.Fatalf("waiting for overload response during partial upload: %v", err)
	}
	defer func() {
		if err := res.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	if res.StatusCode != http.StatusServiceUnavailable || !res.Close {
		t.Fatalf("got %s, close=%v", res.Status, res.Close)
	}
}

func TestShutdownDrainsWrite(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	in, body := singleSlot(t, func(ctx context.Context, _ pmetric.Metrics) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err := in.Start(t.Context(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := in.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	done := make(chan error, 1)
	go func() {
		res, err := http.DefaultClient.Do(request(t.Context(), "http://"+in.endpoint, bytes.NewReader(body)))
		if err == nil {
			err = res.Body.Close()
			if res.StatusCode != 204 {
				err = errors.New(res.Status)
			}
		}
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("early response: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("write stalled")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := in.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown with live batch: %v", err)
	}
	if len(in.inFlight) != 1 {
		t.Fatal("slot released before consumer finished")
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := in.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(in.inFlight) != 0 {
		t.Fatal("leaked slot")
	}
}
