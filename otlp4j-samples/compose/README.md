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

[CollectorDemo](../src/main/java/dev/nthings/otlp4j/samples/CollectorDemo.java) holds both the simulated shop and the gateway. The gateway drops the spans of `synthetic-monitor`, masks `enduser.id`, adds `deployment.environment.name` to every resource, and derives [metrics from the spans](../../docs/components.md#span-metrics). It also reports [its own metrics](../../docs/metrics.md) and [spans](../../docs/tracing.md) as the service `otlp4j-gateway`.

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

Read the calls, errors, and mean duration of every operation from the span metrics:

```sql
SELECT
    ServiceName,
    Attributes['span.name'] AS operation,
    Attributes['span.kind'] AS kind,
    sum(count) AS calls,
    sumIf(count, Attributes['status.code'] = 'STATUS_CODE_ERROR') AS errors,
    round(1000 * sum(seconds) / calls, 1) AS mean_ms
FROM (
    -- The points are cumulative, so the highest one of a series is its total.
    SELECT ServiceName, Attributes, max(Count) AS count, max(Sum) AS seconds
    FROM otel_metrics_histogram
    WHERE MetricName = 'traces.span.metrics.duration'
    GROUP BY ServiceName, Attributes
)
GROUP BY ServiceName, operation, kind
ORDER BY ServiceName, operation, kind;
```

Find the slowest exports of the gateway, and how long the requests in each of them took to receive:

```sql
SELECT
    export.Timestamp, export.items, export.ms,
    count() AS requests,
    round(max(request.Duration) / 1e6, 1) AS slowest_request_ms
FROM (
    SELECT
        Timestamp, SpanId, round(Duration / 1e6, 1) AS ms,
        SpanAttributes['otlp4j.items'] AS items,
        arrayJoin(Links.SpanId) AS request_id
    FROM otel_traces
    WHERE ServiceName = 'otlp4j-gateway' AND SpanName = 'export traces'
) AS export
JOIN otel_traces AS request ON request.SpanId = export.request_id
GROUP BY export.SpanId, export.Timestamp, export.items, export.ms
ORDER BY export.ms DESC
LIMIT 10;
```

Compare what the gateway exported with what ClickHouse stored. The gateway reports every ten seconds, so the first number trails the second while the demo runs:

```sql
SELECT
    (SELECT max(Value) FROM otel_metrics_sum
     WHERE MetricName = 'otlp4j.exporter.export.items'
       AND Attributes['otlp4j.signal'] = 'traces'
       AND Attributes['otlp4j.outcome'] = 'accepted') AS exported_spans,
    (SELECT count() FROM otel_traces WHERE ServiceName != 'otlp4j-gateway') AS stored_spans;
```

The comparison holds for one run of the demo container, because its counters start again at zero with the container.

## Stop it

Stop the demo first to see the gateway deliver what it holds. Its last log line has the number of orders, and `otel_traces` then has four spans of the shop for each of them.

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
