# vmalert receiver for OpenTelemetry

This **alpha** receiver lets VictoriaMetrics vmalert publish recording rule
results and alert state to Kafka through an OpenTelemetry Collector.

## Why it exists

We use Kafka to distribute metrics to several destinations. Downstream
Collectors read from Kafka and write to different metrics backends. Other
consumers read the same stream directly for traffic analysis. We wanted
vmalert’s rule results to reach all of them through the same pipeline.

vmalert speaks VictoriaMetrics Remote Write and Prometheus Remote Write v1.
The Collector’s Prometheus Remote Write receiver accepts v2. This receiver
accepts both formats vmalert sends and passes the results to the Collector’s
metrics pipeline, where the Kafka exporter publishes them.

```mermaid
flowchart LR
    V[vmalert] -->|Remote write| C[Collector with vmalert receiver]
    C -->|Kafka exporter| K[Kafka]
    K --> A[Collector A] --> M[VictoriaMetrics]
    K --> B[Collector B] --> N[Another metrics backend]
    K --> T[Traffic analysis consumers]
```

## What it does

The receiver converts scalar samples to OTLP gauges, preserving metric names,
labels and evaluation timestamps. It translates stale markers so that series
can disappear when a rule stops returning them. It also carries `ALERTS` and
`ALERTS_FOR_STATE`, which lets vmalert restore pending alerts after a restart.

## Get started

For the Kafka pipeline, include this receiver and the Kafka exporter in your
Collector build. Point vmalert’s `-remoteWrite.url` at the receiving Collector.
Keep `-datasource.url` and `-remoteRead.url` pointed at VictoriaMetrics so
vmalert can query metrics and restore alert state. Alert notifications continue
through your existing notifier.

The included [local example](examples/collector.yaml) sends OTLP directly to
VictoriaMetrics so you can test the receiver without Kafka. It includes a
[scoped relabeling rule](examples/relabel.yaml) to prevent extra OTLP scope
labels from changing series identity and interfering with alert restoration.

- [Build and run locally](docs/getting-started.md) with the included Collector manifest and example rules.
- [Receiver reference](docs/receiver.md) covers metric mapping, memory limits, replay sizing, HTTP responses and telemetry.
- [Integration tests](docs/testing.md) compare direct writes with the Collector path for recording rules, alert restoration and staleness.
