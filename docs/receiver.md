# Receiver reference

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

## Concurrent requests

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

## Sizing vmalert replay batches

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

## HTTP responses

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
