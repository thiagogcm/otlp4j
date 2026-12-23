# Exporting OTLP

An OTLP exporter delivers telemetry to a Collector or a backend. Use this guide to configure the destination, the headers, and how long to keep trying.

Protocols, paths, and TLS work the same for receivers and exporters. See [OTLP transport](transport.md).

## Configure an exporter

`OtlpExporterConfig` holds every setting. Pass it to the `OtlpExporterFactory` of a pipeline or gateway, or to an exporter that you [own](transport.md#owned-transports):

```java
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import java.time.Duration;

var config = OtlpExporterConfig.builder()
        .protocol(OtlpProtocol.HTTP)
        .endpoint("https://telemetry.example.com:4318/otlp")
        .compression(Compression.GZIP)
        .timeout(Duration.ofSeconds(3))
        .totalTimeout(Duration.ofSeconds(15))
        .maxRequestBytes(8L * 1024 * 1024)
        .build();
```

**Endpoint.** The scheme of the URL selects plaintext or TLS. A URL without a port means port `80` for `http` and `443` for `https`, as the OTLP exporter specification requires. Only a config without a URL uses the default port of the protocol, 4317 or 4318. For HTTP, the exporter appends the [path of the signal](transport.md#signals-and-paths) to the path of the URL: this example sends traces to `/otlp/v1/traces`.

**Threads.** `export` encodes and compresses the request on the calling thread, and then hands the bytes to the network threads. Exports from several threads therefore compress in parallel.

**Connections.** The exporter opens a connection for the first export that needs one, reuses it, and closes it after 30 seconds without traffic. OTLP/gRPC sends every export over one connection. OTLP/HTTP uses one connection per concurrent export.

## Defaults

| Setting | Default |
| --- | --- |
| Host and path prefix | `localhost`, no prefix |
| TLS and compression | Disabled, `NONE` |
| [Request headers](#request-headers) | None |
| Largest request, before compression | 64 MiB |
| Largest response | 4 MiB |
| Timeout of one attempt, and of all attempts together | 10 seconds each |
| Attempts, including the first | 5 |
| Backoff: first delay, multiplier, jitter, longest delay | 1 second, `1.5`, `0.5`, 5 seconds |
| Wait as long as the server asks | Yes |
| Queue, batching, and redelivery in a pipeline or gateway | See [Exporter queues](queues.md#configure-a-queue) |

## Request headers

An export request takes its headers from three sources. When a name is in several, the lowest row in this table wins:

| Builder method | Value | Use |
| --- | --- | --- |
| `addHeader(key, value)` | Fixed when the config is built | A constant, such as a region |
| `headers(supplier)` | Read on every export | A credential that rotates |
| `forwardHeaders(names...)` | Sent by the client whose telemetry is exported | A tenant id |

Header names are case-insensitive. Concurrent exports call the supplier concurrently, so it must be thread-safe. An invalid header from the supplier makes the export a permanent rejection.

### Forward client headers

A gateway receives telemetry from several clients and exports it as one. To tell the destination which tenant each request belongs to, name the header that carries the tenant:

```java
import dev.nthings.otlp4j.transport.OtlpExporterConfig;

var config = OtlpExporterConfig.builder()
        .endpoint("backend.example.com", 4317)
        .addHeader("x-scope-orgid", "unassigned")
        .forwardHeaders("x-scope-orgid")
        .build();
```

The exporter forwards every value the client sent for the header. Here a client that sends no `x-scope-orgid` is exported as `unassigned`. Without that static header, its telemetry is exported with no tenant.

**Batching.** Telemetry with different values for a forwarded header never shares a request, so tenants stay apart without any batch setting. Each distinct value fills its own requests. A header whose value changes on every request, such as a request id, therefore defeats batching.

**Credentials.** No client header is forwarded unless you name it, because clients authenticate to your gateway, not to its destination. Forward `authorization` only to a destination that may hold those credentials. The queue sends a forwarded credential as it was received, so it can expire while the request waits for redelivery. A header supplier is read again for each redelivery.

**Limits.** A client header value with characters outside printable ASCII and tab cannot be forwarded unchanged. The exporter refuses that telemetry permanently before queueing it, so its sender is told. Binary gRPC metadata (`-bin`) and headers that describe the received message, such as `content-encoding` and `grpc-timeout`, cannot be named: `build()` fails.

An owned `OtlpExporter` forwards the same headers from the `ConsumeContext` passed to `export`.

## Retries and time budgets

Retries run in two layers, one inside the other:

| Layer | Governs | Gives up |
| --- | --- | --- |
| Wire retry (`RetryPolicy`, `TimeoutPolicy`) | One `export` call: up to five attempts within the total timeout | When attempts or the total timeout run out, and `export` completes with the last outcome |
| Queue redelivery (`RedeliveryPolicy`) | One queued request: repeats the whole `export` call | When a wait would pass the five-minute budget, on a permanent rejection, or at shutdown |

One [redelivery](queues.md#redelivery) is one `export` call, so by default each redelivery sends the request up to five times. An owned `OtlpExporter` has the wire retry alone.

`TimeoutPolicy` limits each attempt, and the total time with the waits between attempts. The default total is as long as one attempt, so raise it when several slow attempts should fit. A deadline in the `ConsumeContext` can shorten the total. Whichever ends first settles the export as a retryable `TIMEOUT`.

The wire layer repeats an attempt that ended in one of these ways:

| Protocol | Repeated |
| --- | --- |
| HTTP | `408`, `429`, `502`, `503`, and `504` |
| gRPC | `CANCELLED`, `DEADLINE_EXCEEDED`, `ABORTED`, `OUT_OF_RANGE`, `UNAVAILABLE`, and `DATA_LOSS`. `RESOURCE_EXHAUSTED` only when its `RetryInfo` has a positive delay |
| Both | A refused, reset, or closed connection, and a failed TLS handshake |

The server can say how long to wait before the next attempt:

- **HTTP:** `Retry-After`, in seconds or as a date.
- **gRPC:** `RetryInfo` first, then a positive `grpc-retry-pushback-ms`. A negative one stops the retries, also when the exporter is configured to ignore the server's hints.

## Export outcomes

`export` completes with a `DeliveryResult` that describes the last attempt:

| Wire outcome | Result |
| --- | --- |
| An outcome that the wire layer [repeats](#retries-and-time-budgets) | Retryable, downstream, with the wait that the server asked for |
| Any other HTTP status than `2xx` or gRPC status than `OK`, or a negative gRPC pushback | Permanent, downstream |
| Partial success | `Partial`, never sent again |
| The total time ran out | Retryable, reason `TIMEOUT`, downstream |
| The request could not be prepared: too large, an invalid header, or a payload that cannot be encoded | Permanent, not downstream |
| The exporter is stopping or has stopped | Retryable, reason `SHUTDOWN` |
| HTTP `2xx` whose body is empty or whose content type is not `application/x-protobuf` | Accepted |
| HTTP `2xx` declared protobuf that does not parse, or a response over `maxResponseBytes` | Permanent, downstream |

A `2xx` that cannot be read is never retryable: the server accepted the data, so sending it again would duplicate it. `export` blocks until there is a result. It throws `InterruptedException` when the calling thread is interrupted, which abandons the export, and `IllegalStateException` when the exporter has not been started.

A queue acts on these results. With `noQueue()` they reach the [sender](receiving.md#responses).

## Environment configuration

Environment loading is opt-in through `OtlpExporterConfig.Builder.fromEnvironment()`. A variable fills only a setting the builder left unset, whatever the call order, so a config's `toBuilder()` takes nothing from the environment but headers it lacks. Recognized values are parsed at build time, and malformed applicable values fail even when an explicit value would take precedence.

| Variable under `OTEL_EXPORTER_OTLP_` | Effect |
| --- | --- |
| `ENDPOINT` | Host, optional port (else the scheme default, 80 or 443), HTTP prefix, and TLS scheme; a port set on the builder wins |
| `HEADERS` | Comma-separated `key=value` pairs; percent-decode values |
| `TIMEOUT` | Positive milliseconds for the per-attempt timeout; also the total unless set separately |
| `COMPRESSION` | `gzip` or `none` |
| `CERTIFICATE` | PEM server trust file |
| `CLIENT_CERTIFICATE`, `CLIENT_KEY` | Paired PEM client credentials |
| `INSECURE` | Plaintext when true and no endpoint dictates the scheme |
| `PROTOCOL` | `grpc` or `http/protobuf` selects the protocol; `http/json` is rejected |

Per-signal variables and receiver environment configuration are not implemented. Use separate exporter registrations for different signal endpoints.
