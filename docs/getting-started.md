# Build and run the Collector

## Format and lint

With Go 1.26.7 or newer and GNU Make on Linux or WSL, run these commands
from the repository root. The first run downloads and builds the pinned
golangci-lint release under `_build/tools/`.

- `make fmt` rewrites Go files with gofmt and goimports.
- `make lint` checks formatting and runs the standard linters, including
  govet and staticcheck, with the integration build tag enabled.
- `make check` runs lint and the unit tests. Run the [live tests](testing.md)
  separately when the VictoriaMetrics binaries are available.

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
where you run Builder. The local path lets you build from this checkout before
publishing a tagged release.

## Run locally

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
[examples/relabel.yaml](../examples/relabel.yaml) drops those two labels only
for this scope. Merge it into existing ingestion relabeling on the receiving
VictoriaMetrics or vminsert instance if scope promotion is enabled. Keep
existing rules for other pipelines. If scope promotion is already disabled,
the additional rule is unnecessary. Reserve these two labels for scope data.
