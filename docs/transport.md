# OTLP transport

Add `otlp4j-transport` for OTLP receivers and exporters. It serves and speaks OTLP/gRPC with grpc-java, and OTLP/HTTP with Netty. Its public configuration uses otlp4j and JDK types only.

## Select a protocol

| Use              | gRPC                | HTTP                                     |
| ---------------- | ------------------- | ---------------------------------------- |
| `OtlpProtocol`   | `GRPC`, the default | `HTTP_PROTOBUF`                          |
| Default port     | 4317                | 4318                                     |
| Exporter sends   | Binary protobuf     | Binary protobuf                          |
| Receiver accepts | Binary protobuf     | Binary protobuf and [JSON](#otlpjson)    |

The protocol is part of the configuration: `OtlpExporterConfig.protocol(...)` (or `OTEL_EXPORTER_OTLP_PROTOCOL`) for an exporter, and `OtlpReceiverConfig.protocol(...)` for a receiver. One `OtlpExporterFactory`, `OtlpReceiverFactory`, `OtlpExporter.builder()` and `OtlpReceiver.builder()` serve every protocol. A configuration without a port uses its protocol's default port.

A receiver serves one protocol on one port. To accept both, register two receivers and pass both to the pipeline. This example uses an existing `graph` and `output`:

```java
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverFactory;

var receivers = new OtlpReceiverFactory();
var grpc = graph.receiver(ComponentId.parse("grpc"), receivers, OtlpReceiverConfig.defaults());
var http = graph.receiver(ComponentId.parse("http"), receivers,
        OtlpReceiverConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF).build());
graph.pipeline(PipelineId.of(TRACES), path -> path.from(grpc, http).to(output));
```

Each transport keeps its settings in one place, its config record. The owned builders take a config with `config(...)` and add only what is not a transport setting: routes, a component id, a clock, and a metrics registry.

Both protocols carry all four signals. OTLP/HTTP runs over HTTP/1.1, with or without TLS. It uses `POST` with these routes:

| Signal   | HTTP path                 |
| -------- | ------------------------- |
| Traces   | `/v1/traces`              |
| Metrics  | `/v1/metrics`             |
| Logs     | `/v1/logs`                |
| Profiles | `/v1development/profiles` |

The `Content-Type` of a request selects its encoding: `application/x-protobuf` or `application/json`. A request without that header is read as protobuf. The receiver answers in the encoding of the request, errors included. It rejects any other content type with `415`, unsupported methods with `405`, a malformed body with `400`, and oversized decoded requests with `413`.

Profiles are a `v1development` signal, and a request can name its schema version in the `OTLP-Profiles-Development-Version` header or `otlp-profiles-development-version` gRPC metadata. The receiver reads version 1, which is also what a request without that metadata means. It refuses a repeated value, a malformed value, or any other version before decoding the request, with `400` over HTTP and `INVALID_ARGUMENT` over gRPC. The exporter sends version 1 and omits the optional metadata.

### OTLP/JSON

An HTTP receiver accepts OTLP/JSON for all four signals, on the same port and paths as binary protobuf and without any setting. The `*-otlp-http` exporters of the OpenTelemetry JavaScript SDK send it, and it is easy to write by hand:

```sh
curl http://localhost:4318/v1/traces -H 'Content-Type: application/json' -d '{
  "resourceSpans": [{
    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
    "scopeSpans": [{
      "spans": [{
        "traceId": "5b8efff798038103d269b633813fc60c",
        "spanId": "eee19b7ec3c1b174",
        "name": "GET /cart",
        "kind": 2,
        "startTimeUnixNano": "1544712660000000000",
        "endTimeUnixNano": "1544712661000000000"
      }]
    }]
  }]
}'
```

The encoding is [ProtoJSON](https://protobuf.dev/programming-guides/json/) with the differences that the [OTLP specification](https://opentelemetry.io/docs/specs/otlp/#json-protobuf-encoding) sets:

| Value | Written as |
| --- | --- |
| Field names | lowerCamelCase only. Any other name is an unknown field |
| Trace, span, and profile ids | Hexadecimal, in either case |
| Other bytes | Base64 |
| Enums | The number. A name is refused with `400` |
| 64-bit integers | A string or a number |
| `NaN` and infinite doubles | The strings `"NaN"`, `"Infinity"`, and `"-Infinity"` |

The receiver ignores unknown fields, so an exporter cannot forward them. Binary protobuf keeps them. The receiver translates JSON to protobuf before it dispatches the request, and everything after that point is the same for both encodings. The [size and admission limits](#receiver-admission-and-size-limits) in bytes count the JSON text, which is about twice as long as the same request in protobuf.

The receiver sends no CORS headers. A web page served from another origin needs a proxy that adds them.

## Configure an exporter

`OtlpExporterConfig` holds the protocol, the endpoint, optional HTTP path prefix, headers, TLS, compression, retry policy, timeout policy, request/response byte caps, and the graph exporter's queue and redelivery policy. Use the record's builder for graph factories or pass the built record to an owned exporter.

```java
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import java.time.Duration;

var config = OtlpExporterConfig.builder()
        .protocol(OtlpProtocol.HTTP_PROTOBUF)
        .endpoint("https://telemetry.example.com:4318/otlp")
        .compression(Compression.GZIP)
        .timeout(Duration.ofSeconds(3))
        .totalTimeout(Duration.ofSeconds(15))
        .maxRequestBytes(8L * 1024 * 1024)
        .build();
```

An endpoint URL's scheme selects plaintext or TLS. A URL sets the port: its own, else `80` for `http` and `443` for `https`, as the OTLP exporter specification requires. The builder's seed port (4317 or 4318) applies when no URL is set. For HTTP, the exporter appends the signal path to the prefix: this example sends traces to `/otlp/v1/traces`. The bundled receiver serves the paths in the table; a prefix is useful when a proxy exposes it under another path.

`export` encodes and compresses the request on the calling thread for both protocols, then hands the bytes to the network threads, so exports from several threads compress in parallel.

The exporter opens a connection for the first export that needs one, reuses it, and closes it after 30 seconds without traffic. OTLP/gRPC sends every export over one connection. OTLP/HTTP uses one connection per concurrent export.

### Exporter defaults

| Setting | Default |
| --- | --- |
| Host and path prefix | `localhost`, empty prefix |
| TLS and compression | Disabled, `NONE` |
| Static headers, header supplier, forwarded headers | Empty, absent, none |
| Maximum serialized request | 64 MiB |
| Maximum response | 4 MiB |
| Per-attempt and total timeout | 10 seconds each |
| Maximum attempts, including the initial request | 5 |
| Backoff initial delay, multiplier, jitter, cap | 1 second, `1.5`, `0.5`, 5 seconds |
| Respect positive server retry hints | `true` |
| Graph exporter queue, batching, and redelivery | See [Exporter queues](delivery.md#exporter-queues) |

The shared exporter record requires positive byte caps no larger than `Integer.MAX_VALUE`. To change size caps on an owned builder, create a configuration record and pass it through `.config(config)`.

### Request headers

An export request takes its headers from three sources. When a name is in several, the lowest row in this table wins:

| Builder method | Value | Use |
| --- | --- | --- |
| `addHeader(key, value)` | Fixed when the config is built | A constant, such as a region |
| `headers(supplier)` | Read on every export | A credential that rotates |
| `forwardHeaders(names...)` | Sent by the client whose telemetry is exported | A tenant id |

Header names are case-insensitive. Concurrent exports call the supplier concurrently, so it must be thread-safe. An invalid supplied header makes the export a permanent rejection that is not retried. Outgoing headers do not provide a receiver-side authentication policy.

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

### Queue and redelivery

A graph exporter acknowledges a payload once it is in the exporter's own queue. Its workers merge waiting payloads into requests and export them. An exporter id has one queue per signal, and all of its signals share one wire client. A queue redelivers a request the destination failed retryably, which carries data through an outage longer than the wire retry. See [Exporter queues](delivery.md#exporter-queues) for the semantics.

| Policy | Sets |
| --- | --- |
| `DeliveryQueuePolicy` | Capacity in bytes, consumer count, full-queue behavior, and the batch and persistence policies |
| `BatchPolicy` | Request size range in bytes, longest wait, and extra partition headers |
| `PersistencePolicy` | Directory that keeps the queue on disk, and whether to wait for the storage device |
| `RedeliveryPolicy` | Backoff and the total time to keep trying |

This exporter holds up to 256 MiB per signal and waits up to one second to build requests of at least 2 MiB:

```java
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.time.Duration;
import java.util.List;

var mib = 1024L * 1024;
var config = OtlpExporterConfig.builder()
        .endpoint("backend.example.com", 4317)
        .queue(new DeliveryQueuePolicy(256 * mib, 10, OverflowPolicy.FAIL,
                new BatchPolicy(2 * mib, 4 * mib, Duration.ofSeconds(1), List.of()), null))
        .redelivery(new RedeliveryPolicy(
                new BackoffPolicy(Duration.ofSeconds(2), 1.5, 0.5, Duration.ofSeconds(20)),
                Duration.ofMinutes(10)))
        .build();
```

With `noQueue()` the graph exporter exports synchronously and nothing redelivers: a retryable failure reaches the upstream sender as `503` or `UNAVAILABLE`, and a permanent one as `500` or `INTERNAL`. The queue settings apply to an exporter registered in a gateway or pipeline. An owned `OtlpExporter` from `OtlpExporter.builder()` has no queue: its caller gets the result of the bounded export and decides what to do with it.

### Keep the queue on disk

The queue is in memory unless its policy has a `PersistencePolicy`. On disk it survives a restart and can be larger than the heap. This exporter holds up to 10 GiB per signal and keeps trying until the destination returns:

```java
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.PersistencePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import java.nio.file.Path;
import java.time.temporal.ChronoUnit;

var gib = 1024L * 1024 * 1024;
var config = OtlpExporterConfig.builder()
        .endpoint("backend.example.com", 4317)
        .queue(new DeliveryQueuePolicy(10 * gib, 10, OverflowPolicy.FAIL, BatchPolicy.defaults(),
                PersistencePolicy.in(Path.of("/var/lib/my-gateway/queues"))))
        .redelivery(new RedeliveryPolicy(
                RedeliveryPolicy.defaults().backoff(), ChronoUnit.FOREVER.getDuration()))
        .build();
```

| `fsync` | An acknowledged submission survives | Cost |
| --- | --- | --- |
| `false`, set by `PersistencePolicy.in(directory)` | A crash or kill of the process | A write to the operating system's cache |
| `true` | Also a crash or power loss of the machine | A wait for the storage device, which concurrent senders share |

Leave `fsync` off unless losing the last moments before a machine failure is unacceptable. Read [Persistence](delivery.md#persistence) before you enable the disk: it covers restarts, duplicates, disk space, and what the files contain.

## Receiver admission and size limits

`OtlpReceiverConfig` controls the bind interface, port, TLS, client-authentication mode, decoded-request limit, client-timeout cap, and optional in-flight admission caps.

| Setting | Default | Meaning |
| --- | --- | --- |
| `bindHost` | `localhost` | Listen on the local interface |
| `tls`, `clientAuth` | Disabled, `NONE` | Plaintext without client-certificate authentication |
| `maxInboundMessageSizeBytes` | 64 MiB | Maximum decoded export request |
| `maxClientTimeout` | 30 seconds | Longest time one request may take |
| `maxInFlightRequests` | `0` | Request-count admission cap disabled |
| `maxInFlightBytes` | `0` | Decoded-byte admission cap disabled |
| `throttleRetryAfter` | Absent | No server admission retry hint |

The byte-admission cap spans decoded work in flight. A single request is allowed when nothing else is in flight, even if its size exceeds that cap. The separate per-request limit still applies. Admission caps are not a bound on all network buffers or JVM memory.

For example, this receiver configuration limits concurrent work and advertises a wait when at capacity:

```java
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import java.time.Duration;

var receiverConfig = OtlpReceiverConfig.builder()
        .bindHost("localhost")
        .maxInFlightRequests(64)
        .maxInFlightBytes(32L * 1024 * 1024)
        .throttleRetryAfter(Duration.ofSeconds(1))
        .build();
```

Gzip requests are decoded transparently and checked against the decoded-size limit. The exporter selects request compression; receiver response compression is not configurable.

### Receiver time limits

`maxClientTimeout` keeps a client from holding a request open indefinitely:

| Protocol | Limit |
| --- | --- |
| gRPC | The client's `grpc-timeout`, or `maxClientTimeout` when that is shorter or the client sends none |
| HTTP | `maxClientTimeout` for the request to arrive, then again for it to be processed |

The consumer sees the limit on processing through `ConsumeContext.deadline()`. When a request outlasts it, the receiver cancels the context and tells the client to [try again](delivery.md#receiver-responses). It also cancels the context when the client disconnects. An HTTP client whose request takes too long to arrive is disconnected, and so is one that sends nothing for 60 seconds.

## TLS and client authentication

| TLS value | Use |
| --- | --- |
| `Tls.disabled()` | Plaintext |
| `Tls.systemTrust()` | Client TLS using the JVM's trust store |
| `Tls.trust(path)` or `Tls.trust(bytes)` | Client TLS using a custom PEM trust anchor |
| `Tls.custom(cert, key, trust)` | Server credentials or client-certificate credentials, using PEM paths or byte arrays |

A server requires a certificate and private key. `Tls.systemTrust()` alone cannot configure a server. Client certificate and key material must be supplied together.

Receiver `ClientAuth` controls certificate authentication:

| Mode       | Handshake behavior                                         |
| ---------- | ---------------------------------------------------------- |
| `NONE`     | Do not request a client certificate                        |
| `OPTIONAL` | Verify a presented certificate; accept clients without one |
| `REQUIRE`  | Require and verify a client certificate                    |

`OPTIONAL` and `REQUIRE` need server-side trust material. Missing required TLS material fails startup. For file-backed required mutual TLS:

```java
import dev.nthings.otlp4j.transport.ClientAuth;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.Tls;
import java.nio.file.Path;

var secured = OtlpReceiverConfig.builder()
        .tls(Tls.custom(Path.of("server-cert.pem"), Path.of("server-key.pem"),
                Path.of("client-ca.pem")))
        .clientAuth(ClientAuth.REQUIRE)
        .build();
```

This authenticates certificates at the transport layer. Application authorization remains the host application's responsibility.

## Retries and time budgets

`RetryPolicy` caps attempts and defines backoff. `TimeoutPolicy` caps each attempt and the total delivery time, including waits. A caller's `ConsumeContext` deadline can shorten the total budget: whichever ends first settles the export as a retryable `TIMEOUT`, and only an explicit cancellation of the context cancels it. Set a larger total budget explicitly when several attempts should fit; the default total budget does not grant ten seconds to every attempt.

| Protocol | Retry decisions |
| --- | --- |
| HTTP | Retry `408`, `429`, `502`, `503`, and `504`, plus transport failures |
| gRPC | Retry `CANCELLED`, `DEADLINE_EXCEEDED`, `ABORTED`, `OUT_OF_RANGE`, `UNAVAILABLE`, and `DATA_LOSS`, plus transport failures |
| gRPC resource exhaustion | Retry `RESOURCE_EXHAUSTED` only with a valid positive `RetryInfo` delay |

Successful OTLP responses with partial rejection are terminal and are not retried. Retries run in two layers, one inside the other:

| Layer | Governs | Gives up |
| --- | --- | --- |
| Wire retry (`RetryPolicy`, `TimeoutPolicy`) | One `export` call: up to five attempts within the total timeout | When attempts or the total timeout run out, and `export` completes with the last outcome |
| Queue redelivery (`RedeliveryPolicy`) | One queued request: repeats the whole `export` call | When a wait would pass the five-minute budget, on a permanent rejection, or at shutdown |

One redelivery attempt is one `export` call, so a request reaches the wire up to five times per redelivery attempt by default. The redelivery wait is the larger of its jittered backoff and the retry-after hint the failed export carried. A permanent rejection and a partial success are never redelivered. Neither layer remembers its attempts across a restart, and only a [queue on disk](#keep-the-queue-on-disk) keeps its telemetry. An owned `OtlpExporter` has the wire retry alone, and final failure ends that export operation.

### Export outcomes

`export` completes with a `DeliveryResult` for every wire outcome. The last outcome is classified with the decisions the retry loop used:

| Wire outcome | Result |
| --- | --- |
| HTTP `408`, `429`, `502`, `503`, `504`, a retryable gRPC status, or a transport failure (refused, reset, closed connection, TLS failure) | Retryable, downstream, with the server's wait hint when hints are respected |
| Any other non-2xx HTTP status or gRPC status, `RESOURCE_EXHAUSTED` without `RetryInfo`, or a negative gRPC pushback | Permanent, downstream |
| Total deadline expires | Retryable, reason `TIMEOUT`, downstream |
| Request cannot be prepared (over `maxRequestBytes`, invalid supplied header, unmarshallable payload) | Permanent, not downstream |
| Exporter is stopping or stopped | Retryable, reason `SHUTDOWN` |
| HTTP `2xx` whose body is empty or whose content type is not `application/x-protobuf` | Accepted |
| HTTP `2xx` declared protobuf that does not parse, or a response over `maxResponseBytes` | Permanent, downstream |

A `2xx` that cannot be read is never retryable: the server accepted the data, so re-sending would duplicate it. Caller cancellation and an exporter that was never started complete exceptionally. A graph exporter with `noQueue()` relays these results to its upstream sender; see [receiver responses](delivery.md#receiver-responses).

When positive server hints are enabled, HTTP `Retry-After` accepts delta seconds or an HTTP date. For gRPC, `RetryInfo` takes precedence over positive `grpc-retry-pushback-ms`, then the policy backoff applies. A negative gRPC pushback stops retries even when respecting positive hints is disabled.

The [delivery guide](delivery.md#receiver-responses) maps receiver results to wire responses and explains duplication risks when retrying a path with several destinations.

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

## Queue your own exporter

`OtlpPayloadSizer.exact()` returns a `PayloadSizer` that weighs any payload at the exact serialized size of its OTLP export request. Pass it to a [`QueuedExporter`](public-api.md#core-contracts) around your own exporter to bound that queue in OTLP bytes. A payload received over OTLP or already encoded is weighed at no cost. Any other payload is encoded to weigh it.

`OtlpPayloadCodec.of(signal)` returns the `PayloadCodec` that such a queue needs to keep its payloads on disk. It stores each payload as its OTLP export request, including fields this version does not model.

## Owned transports

An owned exporter is useful for direct delivery without a graph. For an existing trace `batch`:

```java
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;

var config = OtlpExporterConfig.builder().endpoint("localhost", 4317).build();
try (var exporter = OtlpExporter.builder().config(config).build()) {
    exporter.start();
    var result = exporter.export(TRACES, batch).toCompletableFuture().join();
    System.out.println(result);
}
```

Owned receivers register typed `route(signal, consumer)` callbacks before build. Set the config's `ephemeralPort()` for tests and read `port()` after startup. Every accepted signal needs a route.

`build()` does not start wire resources. A started receiver keeps the JVM running until it has shut down; an exporter does not. Owned `start()` calls are idempotent after successful startup, and `flush(timeout)` and `shutdown(timeout)` block until they are done or throw a `TimeoutException`. `close()` uses a ten-second budget. A receiver keeps answering the requests in flight when the caller's wait expires; there is no force-stop API. Graph-owned transports follow the [runtime lifecycle](delivery.md#lifecycle-and-deadlines).
