# Exporting OTLP

An OTLP exporter delivers telemetry to a Collector or a backend. Use this guide to configure the destination, the headers, and how long to keep trying.

Protocols, paths, and TLS work the same for receivers and exporters. See [OTLP transport](transport.md).

## Configure an exporter

`OtlpExporter.grpc(url)` and `OtlpExporter.http(url)` create an exporter. It is an immutable value: each `with` method returns a changed copy, so you can derive several exporters from one. Pass it to a [pipeline](pipelines.md) or [gateway](gateways.md), or [open a client](transport.md#use-a-client-or-server-without-a-gateway) from it.

```java
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.OtlpExporter;
import java.time.Duration;

var exporter = OtlpExporter.http("https://telemetry.example.com:4318/otlp")
        .withCompression(Compression.GZIP)
        .withTimeout(Duration.ofSeconds(3), Duration.ofSeconds(15))
        .withMaxRequestBytes(8L * 1024 * 1024);
```

**Endpoint.** The scheme of the URL selects plaintext or TLS. A URL without a port means port `80` for `http` and `443` for `https`, as the OTLP exporter specification requires. Only an exporter without a URL uses the default port of the protocol, 4317 or 4318. For HTTP, the exporter appends the [path of the signal](transport.md#signals-and-paths) to the path of the URL: this example sends traces to `/otlp/v1/traces`.

**Threads.** An export encodes and compresses the request on the thread that sends it, and then hands the bytes to the network threads. Exports from several threads therefore compress in parallel. Gzip uses its fastest level; `withCompressionLevel` trades time for smaller requests.

**Connections.** The exporter opens a connection for the first export that needs one, reuses it, and closes it after 30 seconds without traffic. OTLP/gRPC sends every export over one connection. OTLP/HTTP uses one connection per concurrent export.

A connection can go silent without closing, for example when its host dies or a load balancer forgets it. The exporter then opens another one after the first attempt that times out:

- **OTLP/HTTP** closes the connection of every attempt that times out.
- **OTLP/gRPC** replaces its connection when the endpoint has answered nothing since the attempt that timed out was sent, and for at least a second. A single slow request therefore does not cost the others their connection, and those still in flight can finish on the old one. When the connection never finishes opening, the exporter starts over after two minutes.

## Defaults

| Setting                                                  | Default                                            |
| -------------------------------------------------------- | -------------------------------------------------- |
| Host and path prefix                                     | `localhost`, no prefix                             |
| TLS and compression                                      | Disabled, `NONE`                                   |
| [Request headers](#request-headers)                      | None                                               |
| Largest request, before compression                      | 64 MiB                                             |
| Largest response                                         | 4 MiB                                              |
| Timeout of one attempt, and of all attempts together     | 10 seconds each                                    |
| Attempts, including the first                            | 5                                                  |
| Backoff: first delay, multiplier, jitter, longest delay  | 1 second, `1.5`, `0.5`, 5 seconds                  |
| Wait as long as the server asks                          | Yes                                                |
| Queue, batching, and redelivery in a pipeline or gateway | See [Exporter queues](queues.md#configure-a-queue) |

## Request headers

An export request takes its headers from three sources. When a name is in several, the lowest row in this table wins:

| Method                                        | Value                                          | Use                          |
| --------------------------------------------- | ---------------------------------------------- | ---------------------------- |
| `withHeader(name, value)`, `withHeaders(map)` | Fixed                                          | A constant, such as a region |
| `withHeaders(supplier)`                       | Read on every export                           | A credential that rotates    |
| `withForwardedHeaders(names...)`              | Sent by the client whose telemetry is exported | A tenant id                  |

Header names are case-insensitive. Concurrent exports call the supplier concurrently, so it must be thread-safe.

A supplier that throws, or supplies an invalid header, makes the export a retryable rejection. The [queue](queues.md#redelivery) then calls it again for each redelivery, so telemetry survives a short failure of the service that issues the token.

### Forward client headers

A gateway receives telemetry from several clients and exports it as one. To tell the destination which tenant each request belongs to, name the header that carries the tenant:

```java
import dev.nthings.otlp4j.transport.OtlpExporter;

var exporter = OtlpExporter.grpc("http://backend.example.com:4317")
        .withHeader("x-scope-orgid", "unassigned")
        .withForwardedHeaders("x-scope-orgid");
```

The exporter forwards every value the client sent for the header. Here a client that sends no `x-scope-orgid` is exported as `unassigned`. Without that static header, its telemetry is exported with no tenant.

**Batching.** Telemetry with different values for a forwarded header never shares a request, so tenants stay apart without any batch setting. Each distinct value fills its own requests. A header whose value changes on every request, such as a request id, therefore defeats batching.

**Credentials.** No client header is forwarded unless you name it, because clients authenticate to your gateway, not to its destination. Forward `authorization` only to a destination that may hold those credentials. The queue sends a forwarded credential as it was received, so it can expire while the request waits for redelivery. A header supplier is read again for each redelivery.

**Limits.** A client header value with characters outside printable ASCII and tab cannot be forwarded unchanged. The exporter refuses that telemetry permanently before queueing it, so its sender is told. Binary gRPC metadata (`-bin`) and headers that describe the received message, such as `content-encoding` and `grpc-timeout`, cannot be named: `withForwardedHeaders` throws.

An `OtlpClient` forwards the same headers from the `ConsumeContext` passed to `export`.

## Retries and time budgets

Retries run in two layers, one inside the other:

| Layer                                                                     | Governs                                                  | Gives up                                                                                |
| ------------------------------------------------------------------------- | -------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| Wire retry, set with `withRetry` and `withTimeout`                        | One export: up to five attempts within the total timeout | When the attempts or the total timeout run out. The last outcome is the result          |
| Queue redelivery, set in the [`QueuePolicy`](queues.md#configure-a-queue) | One queued request: repeats the whole export             | When a wait would pass the five-minute budget, on a permanent rejection, or at shutdown |

One [redelivery](queues.md#redelivery) is one export, so by default each redelivery sends the request up to five times. An `OtlpClient` has the wire retry alone.

`withTimeout(perAttempt, total)` limits each attempt, and the total time with the waits between attempts. `withTimeout(timeout)` sets both to the same value, as the default does, so set a longer total when several slow attempts should fit. A deadline in the `ConsumeContext` can shorten the total. Whichever ends first settles the export as a retryable `TIMEOUT`.

The wire layer repeats an attempt that ended in one of these ways:

| Protocol | Repeated                                                                                                                                                         |
| -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| HTTP     | `408`, `429`, `502`, `503`, and `504`                                                                                                                            |
| gRPC     | `CANCELLED`, `DEADLINE_EXCEEDED`, `ABORTED`, `OUT_OF_RANGE`, `UNAVAILABLE`, and `DATA_LOSS`. `RESOURCE_EXHAUSTED` only when its `RetryInfo` has a positive delay |
| Both     | A refused, reset, or closed connection, and a failed TLS handshake                                                                                               |

The server can say how long to wait before the next attempt:

- **HTTP:** `Retry-After`, in seconds or as a date.
- **gRPC:** `RetryInfo` first, then a positive `grpc-retry-pushback-ms`. A negative one stops the retries, also when the exporter is configured to ignore the server's hints.

A wait of more than a year counts as one year.

## Export outcomes

The [`DeliveryResult`](delivery.md#submission-results) of an export describes the last attempt:

| Wire outcome                                                                                         | Result                                                         |
| ---------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| An outcome that the wire layer [repeats](#retries-and-time-budgets)                                  | Retryable, downstream, with the wait that the server asked for |
| Any other HTTP status than `2xx` or gRPC status than `OK`, or a negative gRPC pushback               | Permanent, downstream                                          |
| Partial success                                                                                      | `Partial`, never sent again                                    |
| The total time ran out                                                                               | Retryable, reason `TIMEOUT`, downstream                        |
| The request could not be prepared: too large, an invalid header, or a payload that cannot be encoded | Permanent, not downstream                                      |
| The exporter is stopping or has stopped                                                              | Retryable, reason `SHUTDOWN`                                   |
| HTTP `2xx` whose body is empty or whose content type is not `application/x-protobuf`                 | Accepted                                                       |
| HTTP `2xx` declared protobuf that does not parse, or a response over `withMaxResponseBytes`          | Permanent, downstream                                          |

A `2xx` that cannot be read is never retryable: the server accepted the data, so sending it again would duplicate it. An export blocks its thread until there is a result. An interruption of that thread abandons the export and throws an `InterruptedException`.

A queue acts on these results. With `withoutQueue()` they reach the [sender](receiving.md#responses).

## Environment configuration

`OtlpExporter.fromEnvironment()` creates an exporter from the standard environment variables. It throws when one of them is malformed. Nothing else reads the environment. Your `with` calls change what the variables say:

```java
var exporter = OtlpExporter.fromEnvironment().withCompression(Compression.GZIP);
```

| Variable under `OTEL_EXPORTER_OTLP_` | Effect                                                                                |
| ------------------------------------ | ------------------------------------------------------------------------------------- |
| `ENDPOINT`                           | Host, optional port (else the scheme default, 80 or 443), HTTP prefix, and TLS scheme |
| `HEADERS`                            | Comma-separated `key=value` pairs; percent-decode values                              |
| `TIMEOUT`                            | Positive milliseconds, for one attempt and in total                                   |
| `COMPRESSION`                        | `gzip` or `none`                                                                      |
| `CERTIFICATE`                        | PEM server trust file                                                                 |
| `CLIENT_CERTIFICATE`, `CLIENT_KEY`   | Paired PEM client credentials                                                         |
| `INSECURE`                           | Plaintext when true and no endpoint dictates the scheme                               |
| `PROTOCOL`                           | `grpc` or `http/protobuf` selects the protocol; `http/json` is rejected               |

Per-signal variables and receiver environment configuration are not implemented. Use a separate exporter for each endpoint.
