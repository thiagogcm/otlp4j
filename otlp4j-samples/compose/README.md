# Gateway with a Collector and ClickHouse

This Docker Compose project runs an otlp4j gateway in front of an OpenTelemetry Collector that stores every signal in ClickHouse. Use it to see how the gateway behaves against a real destination, or as a place to send your own telemetry. It needs Docker with Compose, and no JDK.

```mermaid
flowchart LR
    subgraph demo
        Traffic[Simulated shop] -->|OTLP/gRPC| Gateway[otlp4j gateway]
    end
    Host[Your application] -.->|localhost:4317| Gateway
    Gateway -->|OTLP/gRPC, gzip| Collector[OpenTelemetry Collector]
    Collector --> ClickHouse[(ClickHouse)]
```

[CollectorDemo](../src/main/java/dev/nthings/otlp4j/samples/CollectorDemo.java) holds both the simulated shop and the gateway. The gateway drops the spans of `synthetic-monitor`, masks `enduser.id`, and adds `deployment.environment.name` to every resource. It also reports [its own metrics](../../docs/metrics.md) as the service `otlp4j-gateway`.

## Run it

From the repository root:

```sh
docker compose -f otlp4j-samples/compose/compose.yaml up --build --detach
```

With `just`, the same command is `just demo up --build --detach`. The first run downloads the images and the Maven dependencies.

| Setting | Default | Effect |
| --- | --- | --- |
| `DEMO_ORDERS_PER_SECOND` | 5 | Orders that the shop places. Each one produces four spans and one log record |

To add your own telemetry, export it over OTLP/gRPC to `localhost:4317`.

## Query the signals

Open a ClickHouse client:

```sh
docker compose -f otlp4j-samples/compose/compose.yaml exec clickhouse \
  clickhouse-client --user otel --password otel --database otel
```

The browser console at <http://localhost:8123/play> takes the same user and password.

| Signal | Table |
| --- | --- |
| Traces | `otel_traces` |
| Logs | `otel_logs` |
| Metrics | `otel_metrics_sum`, `otel_metrics_gauge`, `otel_metrics_histogram` |
| Profiles | `otel_profiles`, with one row per sample |

Follow a declined order from its log record to its spans:

```sql
SELECT Timestamp, ServiceName, SpanName, StatusCode, Duration / 1e6 AS ms
FROM otel_traces
WHERE TraceId = (SELECT TraceId FROM otel_logs WHERE SeverityText = 'ERROR' LIMIT 1)
ORDER BY Timestamp;
```

Compare what the gateway exported with what ClickHouse stored. The gateway reports every ten seconds, so the first number trails the second while the demo runs:

```sql
SELECT
    (SELECT max(Value) FROM otel_metrics_sum
     WHERE MetricName = 'otlp4j.exporter.export.items'
       AND Attributes['otlp4j.signal'] = 'traces'
       AND Attributes['otlp4j.outcome'] = 'accepted') AS exported_spans,
    (SELECT count() FROM otel_traces) AS stored_spans;
```

The comparison holds for one run of the demo container, because its counters start again at zero with the container.

## Stop it

Stop the demo first to see the gateway deliver what it holds. Its last log line has the number of orders, and `otel_traces` then has four spans for each of them.

```sh
docker compose -f otlp4j-samples/compose/compose.yaml stop demo
```

Remove the containers and the stored telemetry:

```sh
docker compose -f otlp4j-samples/compose/compose.yaml down --volumes
```

## Limits

- **Local use only.** The credentials are in the files, and nothing is encrypted. The published ports accept connections from the same machine only.
- **Profiles are experimental** in OTLP, in the Collector, and in its ClickHouse exporter. The Collector needs the feature gate that [compose.yaml](compose.yaml) sets.
- **The Collector keeps its queue in memory.** What it has accepted and not yet written is lost if its container is killed. See [Delivery and lifecycle](../../docs/delivery.md) for what the gateway guarantees up to that point.
