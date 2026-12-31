# vmalert receiver

An alpha OpenTelemetry Collector metrics receiver for VictoriaMetrics vmalert.
It accepts HTTP POST requests at `/api/v1/write` with Zstandard (VictoriaMetrics)
or block Snappy (Prometheus remote write v1) compression. Both carry the same
scalar WriteRequest payload. This receiver is intended for a dedicated vmalert
pipeline. It does not infer counter types or implement general Prometheus ingestion.

## Build

Use Go 1.26.7 or newer. From this repository's root, run

```sh
go test ./...
go vet ./...
go run go.opentelemetry.io/collector/cmd/builder@v0.167.0 --config builder.yaml
```

The included manifest builds a minimal Collector with the receiver, the file
and environment configuration providers and the OTLP HTTP exporter. For your own distribution,
copy the receiver entry and set `path` to this checkout relative to the directory
where you run Builder. The local module name `example.com/vmalertreceiver` is
a placeholder. Change it in go.mod and builder.yaml before publishing.

## Run

For a local test, start a single-node VictoriaMetrics instance on port 8428
with `-relabelConfig=examples/relabel.yaml`. Run
`_build/otelcol-vmalert --config=examples/collector.yaml` (add .exe on Windows).
The example listens on loopback port 18428 to avoid a conflict with storage.
Point vmalert at the Collector **base URL**. Leave automatic path appending enabled.

```sh
vmalert -rule=examples/rules.yaml \
  -datasource.url=http://127.0.0.1:8428 \
  -remoteWrite.url=http://127.0.0.1:18428 \
  -remoteRead.url=http://127.0.0.1:8428
```

Use your existing notifier settings for alerting rules. Alert notifications
remain separate from the ALERTS and ALERTS_FOR_STATE metrics. Keep the datasource
and remote read pointed at VictoriaMetrics. The example disables the exporter
queue so the HTTP response reflects the synchronous pipeline result.

### Preserve series identity

VictoriaMetrics v1.159.0 promotes OTLP scope metadata to labels by default.
Without relabeling, the stored series acquired `scope.name="vmalertreceiver"`
and `scope.version="unknown"` during replay. The rule in
[examples/relabel.yaml](examples/relabel.yaml) drops those two labels only
for this scope. Merge it into existing ingestion relabeling on the receiving
VictoriaMetrics or vminsert instance if scope promotion is enabled. Keep
existing rules for other pipelines. If scope promotion is already disabled,
the additional rule is unnecessary. Reserve these two labels for scope data.

## Mapping and limits

- Every scalar becomes a gauge point. The metric name comes from `__name__`.
  All other labels, including job and instance, stay on the point. No resource
  attributes are inferred. Multiple samples retain their original timestamps.
- Prometheus stale NaNs become OTLP NoRecordedValue flags. Other NaNs remain NaNs.
- Metadata is ignored. Histograms, exemplars, duplicate label keys, missing
  metric names and out-of-range timestamps cause rejection of the whole batch.
- The default endpoint is `localhost:8428`. Standard Collector HTTP server
  options apply. The default `max_request_body_size` is 33554432 bytes.
  `compression_algorithms` accepts zstd and snappy. Keep both enabled for fallback.
- A successful write returns 204. Transient downstream failures return 503.
  Avoid processors that change series identity or drop stale samples when
  sending rule results back to VictoriaMetrics.

## Integration tests

On Linux or WSL, put `victoria-metrics-prod` and `vmalert-prod` on PATH and run
`bash examples/roundtrip.sh` from this directory after building the Collector.
The script needs Python 3.10+ and GNU date. Set `COLLECTOR` to override the
binary path. The test writes logs and databases to a temporary directory.

With the Collector built, place the official Windows amd64 VictoriaMetrics
and vmalert binaries in the same directory, using their original release names.
In PowerShell 7, run

```powershell
./examples/roundtrip.ps1 -BinDir C:\path\to\binaries
```

Both scripts need unused local ports 8428, 18428 and 18429. Each starts two
isolated single-node instances and the Collector, replays the same five-minute
window directly and through OTLP, compares the exported samples, then stops
its processes. Windows data and logs remain under the ignored `_build/test-*` directory.
The replay covers recording rules. Unit tests cover alert series and stale flags.
