# OTLP transport

Add `otlp4j-transport` to receive and export OTLP. It serves and speaks OTLP/gRPC with grpc-java, and OTLP/HTTP with Netty. Its public configuration uses otlp4j and JDK types only.

This guide covers what receivers and exporters have in common. Continue with the guide for the side you configure:

| Task                                                                | Guide                          |
| ------------------------------------------------------------------- | ------------------------------ |
| Limit what a receiver accepts, and see what it answers              | [Receiving OTLP](receiving.md) |
| Set the endpoint, headers, retries, and time budgets of an exporter | [Exporting OTLP](exporting.md) |
| Size, batch, and persist the queue of an exporter                   | [Exporter queues](queues.md)   |

## Select a protocol

| Use              | gRPC                                         | HTTP                                              |
| ---------------- | -------------------------------------------- | ------------------------------------------------- |
| Create it with   | `OtlpExporter.grpc()`, `OtlpReceiver.grpc()` | `OtlpExporter.http()`, `OtlpReceiver.http()`      |
| Default port     | 4317                                         | 4318                                              |
| Exporter sends   | Binary protobuf                              | Binary protobuf                                   |
| Receiver accepts | Binary protobuf                              | Binary protobuf and [JSON](receiving.md#otlpjson) |

When the protocol is known only at run time, use `OtlpExporter.of(protocol)` or `OtlpReceiver.of(protocol)`. An exporter can also take it from the [environment](exporting.md#environment-configuration).

A receiver serves one protocol on one port. To accept both, register two receivers and pass both to the pipeline. This example uses an existing `gateway` and `backend`:

```java
import dev.nthings.otlp4j.transport.OtlpReceiver;

var grpc = gateway.receiver("grpc", OtlpReceiver.grpc());
var http = gateway.receiver("http", OtlpReceiver.http());
gateway.traces().from(grpc, http).to(backend);
```

## Signals and paths

Both protocols carry all four signals. OTLP/HTTP runs over HTTP/1.1, with or without TLS. It uses `POST` with these routes:

| Signal   | HTTP path                 |
| -------- | ------------------------- |
| Traces   | `/v1/traces`              |
| Metrics  | `/v1/metrics`             |
| Logs     | `/v1/logs`                |
| Profiles | `/v1development/profiles` |

Profiles are a `v1development` signal, and a request can name its schema version in the `OTLP-Profiles-Development-Version` header or `otlp-profiles-development-version` gRPC metadata. The receiver reads version 1, which is also what a request without that metadata means. It refuses a repeated value, a malformed value, or any other version before decoding the request, with `400` over HTTP and `INVALID_ARGUMENT` over gRPC. The exporter sends version 1 and omits the optional metadata.

## TLS and client authentication

| TLS value                               | Use                                                                                                              |
| --------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `Tls.disabled()`                        | Plaintext                                                                                                        |
| `Tls.systemTrust()`                     | Client TLS using the JVM's trust store                                                                           |
| `Tls.trust(path)` or `Tls.trust(bytes)` | Client TLS using a custom PEM trust anchor                                                                       |
| `Tls.certificate(cert, key)`            | A server's certificate, or the certificate a client presents. Such a client trusts what the JVM trusts           |
| `Tls.certificate(cert, key, trust)`     | The same, with a trust anchor of its own: for the client to check the server, or for the server to check clients |

Certificates and keys are in PEM form, from paths or byte arrays. A server needs a certificate and its key, so `Tls.systemTrust()` alone cannot configure one.

`withClientAuth` on a receiver sets what it asks of a client's certificate:

| Mode       | Handshake behavior                                         |
| ---------- | ---------------------------------------------------------- |
| `NONE`     | Do not request a client certificate                        |
| `OPTIONAL` | Verify a presented certificate; accept clients without one |
| `REQUIRE`  | Require and verify a client certificate                    |

`OPTIONAL` and `REQUIRE` need server-side trust material. Missing required TLS material fails startup. For file-backed required mutual TLS:

```java
import dev.nthings.otlp4j.transport.ClientAuth;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import dev.nthings.otlp4j.transport.Tls;
import java.nio.file.Path;

var secured = OtlpReceiver.grpc()
        .withTls(Tls.certificate(
                Path.of("server-cert.pem"), Path.of("server-key.pem"), Path.of("client-ca.pem")))
        .withClientAuth(ClientAuth.REQUIRE);
```

This authenticates certificates at the transport layer. Application authorization remains the host application's responsibility.

## Use a client or server without a gateway

An application that only sends or only receives needs no pipeline. `open()` on an exporter returns an `OtlpClient`, which sends each batch and waits for the answer. For an existing trace `batch`:

```java
import dev.nthings.otlp4j.transport.OtlpExporter;

try (var client = OtlpExporter.grpc("http://localhost:4317").open()) {
    System.out.println(client.export(batch));
}
```

`open(consumers)` on a receiver returns an `OtlpServer`, which hands the telemetry of each signal to a consumer of yours:

```java
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.transport.OtlpReceiver;

var consumers = SignalConsumers.of(Signal.TRACES, (context, payload) -> {
    System.out.println("Received " + payload.itemCount() + " span(s)");
    return DeliveryResult.accepted();
});
try (var server = OtlpReceiver.grpc().withAnyPort().open(consumers)) {
    System.out.println("Send OTLP/gRPC to localhost:" + server.port());
    // Keep the server open while the application serves traffic.
}
```

Add consumers for more signals with `with(signal, consumer)`. The server refuses a signal without a consumer retryably.

|                     | `OtlpClient`                                                                                                   | `OtlpServer`                                                                  |
| ------------------- | -------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| Queue               | None. The caller gets the [outcome of the export](exporting.md#export-outcomes) and decides what to do with it | None. The sender gets the result of the consumer                              |
| Threads             | Any number of threads can export at the same time                                                              | Each request runs on a virtual thread, so a consumer may block                |
| JVM                 | Does not keep it running                                                                                       | Keeps it running until the server is closed                                   |
| `shutdown(timeout)` | Waits for the exports in flight                                                                                | Waits for the requests in flight, which are still answered when the wait ends |

`close()` shuts either down within ten seconds. To report [metrics](metrics.md) and [spans](tracing.md), pass a context, such as `ComponentContext.of("otlp/client").withMetrics(metrics)`, as the first argument of `open`.

## Native images

To build a native image of an application that uses the transport, use the latest innovation release of GraalVM 25 (`25i`). CI tests that release only, and older ones are not supported. The long-term release, GraalVM 25.0, builds an image in which Netty cannot free the memory of large requests, so they fail.

The `otlp4j-transport` JAR lists the types that Netty, gRPC, and protobuf reach by reflection to carry OTLP. An application does not have to list them, not even in an image built with `--exact-reachability-metadata`. It still needs metadata for the reflection of its own code and of its other libraries, such as its logging backend.
