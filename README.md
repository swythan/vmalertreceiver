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
where you run Builder. The local path lets you build from this checkout before
publishing a tagged release.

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
- The following positive limits apply to each request before OTLP construction.
  The receiver decodes the full protobuf first. Concurrent requests each get
  their own budget. The byte counts measure payloads, so allow extra memory
  for Go objects and downstream processing.

| Setting | Default | What counts |
| --- | ---: | --- |
| `max_points` | 100000 | All scalar samples, including stale markers |
| `max_labels_per_series` | 128 | Labels on one series, including `__name__` |
| `max_attributes` | 500000 | All point attributes after repeating labels for each sample |
| `max_attribute_bytes` | 33554432 | Total key and value bytes across those attributes |

### Concurrent requests

`max_concurrent_requests` defaults to 4 per receiver instance and accepts
integers from 1 to 1024. Each write occupies a slot before the receiver reads
the body and holds it until synchronous pipeline processing returns. A busy
receiver immediately returns HTTP 503 so vmalert can retry. Watch for retries
and full sender queues if the pipeline stays busy.

At the default limits four simultaneous batches can contain up to 128 MiB
of decoded protobuf payloads, 400,000 points and two million attributes.
Compressed input, decompression buffers, decoded objects, OTLP data, exporter
queues and other pipelines also use memory. These counts are per receiver
instance. Budget for all instances in the process and measure peak memory
with representative batches before increasing concurrency.

### Sizing vmalert replay batches

**HTTP 413 rejects the entire write.** vmalert treats this as a permanent
failure and can discard the batch. Check rejected requests and vmalert's
`vmalert_remotewrite_dropped_rows_total` during replay. After a rejection,
identify the affected window and replay it with smaller batches.

Two vmalert settings control different parts of the calculation. In v1.159.0,

- `-remoteWrite.maxBatchSize` defaults to 10,000 **series entries** per flush.
  Each entry can contain many samples. A timed flush can send a smaller batch.
- `-replay.maxDatapointsPerQuery` defaults to 1,000. vmalert multiplies this
  number by the group interval to choose each range query's duration. For a
  dense recording rule at the group interval, budget for **one extra sample
  per series** because the query can include both endpoints. Check the actual
  output for your datasource and rules, especially alert state transitions.

For a conservative estimate, multiply the maximum entries per batch by the
largest samples per entry. Keep that result below `max_points`. Multiply it
by the largest non-name label count for `max_attributes`, and separately by
the largest sum of non-name label key and value lengths in UTF-8 bytes for
`max_attribute_bytes`. Check `max_labels_per_series` including `__name__`
on each entry. Include all labels added by vmalert. If a single series has
too many labels, reducing either batch setting leaves that count unchanged.

For example, start a recording-rule replay with these additional flags

```sh
-remoteWrite.maxBatchSize=100 -replay.maxDatapointsPerQuery=100
```

With ten ordinary labels totaling at most 400 bytes per series, a full
batch of 100 entries with 101 samples each consumes these budgets.

| Limit | Example | Receiver default |
| --- | ---: | ---: |
| Points | 10,100 | 100,000 |
| Labels per series | 11 | 128 |
| Attributes | 101,000 | 500,000 |
| Attribute bytes | 4,040,000 | 33,554,432 |

Check compressed and decoded protobuf sizes independently against
`max_request_body_size` (32 MiB each by default). The wire format stores
labels once per entry. In a WSL replay with 105 input series, a one-minute
interval and a 205-minute window, the largest full request had 10,100 points,
101,000 attributes and 197,895 decoded bytes. Its labels used at most 74 bytes
per point. Compression and encoded size vary with data, so measure a trial
batch and leave headroom for longer labels and additional series. Reduce the
series batch size first for wide results and shorten the replay query window
when even a single series has too many samples.

### HTTP responses

A successful write returns 204. Transient downstream failures return 503.
Invalid series and permanent pipeline failures return 422. Malformed payloads
return 400 and unsupported formats return 415. vmalert can switch future
writes to Snappy after a 400 or 415 response to a Zstandard request.
Avoid processors that change series identity or drop stale samples when
sending rule results back to VictoriaMetrics.

## Receiver telemetry

The example disables internal metrics for isolated tests. To observe the
receiver locally, remove the `service.telemetry.metrics.level: none` override
and use the Collector's default internal metrics endpoint. For example, run

```sh
curl -fsS http://127.0.0.1:8888/metrics | grep 'otelcol_receiver_.*receiver="vmalert"'
```

The standard receiver counters `otelcol_receiver_accepted_metric_points` and
`otelcol_receiver_refused_metric_points` count points delivered successfully
and points refused by the pipeline respectively. Counts are captured before
processors can modify the batch. A successful handoff can precede storage
when the pipeline uses a queue.

Use `otelcol_receiver_vmalert_rejected_requests` for writes rejected before
handoff. Each contributes one request and zero points. The `reason` label is
`overloaded` for HTTP 503 at capacity, `limit` for 413, `unsupported` for 415,
or `invalid` for malformed
payloads and invalid series. A downstream 422 or 503 contributes only to the
standard pipeline telemetry. Prometheus may append `_total` to counters.

With the optional `receiverhelper.newReceiverMetrics` feature gate enabled,
the Collector also reports request outcomes and separates internal failures
from downstream refusals. The reason counter breaks down pre-pipeline errors
already included in those request outcomes. Avoid adding the two together.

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
The replay covers recording rules.

### Live alert lifecycle and staleness (Linux or WSL)

Use the same binaries as the replay test, Go, and a locally built Collector.
The integration test was verified with VictoriaMetrics and vmalert v1.159.0
and Collector Builder v0.167.0. From the repository root run

```sh
go test -tags integration -count=1 -timeout 2m -v ./integration
```

The test uses fresh storage and dynamically chosen loopback ports. It starts
one vmalert and VictoriaMetrics pair for direct writes and another pair for
writes through the Collector and OTLP. Both evaluate the same time-limited
rule for two instances at two-second intervals. Notifications go to vmalert's
blackhole notifier. Allow about 75 seconds for the two runs on an idle machine.

After both stores show pending alerts, the test restarts both evaluators.
It checks the restored flag and original activation time via the vmalert API,
then queries VictoriaMetrics before and after firing and resolution. It checks
the disappearance of the recording series and the stale markers for pending
and firing ALERTS, ALERTS_FOR_STATE and the recording rule. A separate Snappy
write injects ordinary and stale NaNs explicitly because instant queries
filter ordinary NaNs. Only the stale marker should end the previous value's
visibility. The test compares exported labels, timestamps and values across
both paths after applying the scoped relabeling rule on the OTLP side.

Both evaluators align to the same two-second clock and finish sending the
same pending evaluation before shutdown. The normal case restarts both
evaluators together. The staggered case delays
the second launch by 2.2 seconds to cross a two-second evaluation boundary.
For each rule, the test reads the evaluation timestamps from vmalert's rule
API before shutdown and after restart. Only ticks strictly between those
evaluations qualify as missed. At such ticks the comparison allows exactly
the pending samples that the stopped rule would have repeated for both
instances. All other stored samples must match, including the boundary ticks,
stale markers and activation times. A regression test removes individual
samples to verify the comparison still detects losses.

Set `COLLECTOR` to an absolute binary path to override the default. The test
stops its child processes and keeps the logged temporary directory on failure.
