# OTLP transport

Add `otlp4j-transport` to receive and export OTLP. It serves and speaks OTLP/gRPC with grpc-java, and OTLP/HTTP with Netty. Its public configuration uses otlp4j and JDK types only.

This guide covers what receivers and exporters have in common. Continue with the guide for the side you configure:

| Task | Guide |
| --- | --- |
| Limit what a receiver accepts, and see what it answers | [Receiving OTLP](receiving.md) |
| Set the endpoint, headers, retries, and time budgets of an exporter | [Exporting OTLP](exporting.md) |
| Size, batch, and persist the queue of an exporter | [Exporter queues](queues.md) |

## Select a protocol

| Use | gRPC | HTTP |
| --- | --- | --- |
| `OtlpProtocol` | `GRPC`, the default | `HTTP` |
| Default port | 4317 | 4318 |
| Exporter sends | Binary protobuf | Binary protobuf |
| Receiver accepts | Binary protobuf | Binary protobuf and [JSON](receiving.md#otlpjson) |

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
        OtlpReceiverConfig.builder().protocol(OtlpProtocol.HTTP).build());
graph.pipeline(PipelineId.of(TRACES), path -> path.from(grpc, http).to(output));
```

## Signals and paths

Both protocols carry all four signals. OTLP/HTTP runs over HTTP/1.1, with or without TLS. It uses `POST` with these routes:

| Signal | HTTP path |
| --- | --- |
| Traces | `/v1/traces` |
| Metrics | `/v1/metrics` |
| Logs | `/v1/logs` |
| Profiles | `/v1development/profiles` |

Profiles are a `v1development` signal, and a request can name its schema version in the `OTLP-Profiles-Development-Version` header or `otlp-profiles-development-version` gRPC metadata. The receiver reads version 1, which is also what a request without that metadata means. It refuses a repeated value, a malformed value, or any other version before decoding the request, with `400` over HTTP and `INVALID_ARGUMENT` over gRPC. The exporter sends version 1 and omits the optional metadata.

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

The owned builders take the same config records as the factories, through `config(...)`, and add only what is not a transport setting: a component id, a clock, [metrics](metrics.md), [tracing](tracing.md), and the routes of a receiver. Owned receivers register typed `route(signal, consumer)` callbacks before build. Set the config's `ephemeralPort()` for tests and read `port()` after startup. Every accepted signal needs a route.

`build()` does not start wire resources. A started receiver keeps the JVM running until it has shut down; an exporter does not. Owned `start()` calls are idempotent after successful startup, and `flush(timeout)` and `shutdown(timeout)` block until they are done or throw a `TimeoutException`. `close()` uses a ten-second budget. A receiver keeps answering the requests in flight when the caller's wait expires; there is no force-stop API. Graph-owned transports follow the [runtime lifecycle](delivery.md#lifecycle-and-deadlines).
