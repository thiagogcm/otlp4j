# Receiving OTLP

An OTLP receiver accepts telemetry from the network and passes it to your pipelines. Use this guide to configure it, to protect the process from too much traffic, and to look up what a sender is told.

Protocols, paths, and TLS work the same for receivers and exporters. See [OTLP transport](transport.md).

## Configure a receiver

`OtlpReceiver.grpc()` listens for OTLP/gRPC on `localhost`, and `OtlpReceiver.http()` does so for OTLP/HTTP. A receiver is an immutable value: each `with` method returns a changed copy. Set `withBindHost` to accept telemetry from other machines.

| Method                      | Default                | Meaning                                                                   |
| --------------------------- | ---------------------- | ------------------------------------------------------------------------- |
| `withPort`, `withAnyPort`   | 4317, or 4318 for HTTP | Port to listen on. `withAnyPort()` takes any free port                    |
| `withBindHost`              | `localhost`            | Address to listen on. `0.0.0.0` or `::` means every interface             |
| `withTls`, `withClientAuth` | Disabled, `NONE`       | [TLS and client certificates](transport.md#tls-and-client-authentication) |
| `withMaxRequestBytes`       | 64 MiB                 | Largest request, after decompression                                      |
| `withRequestTimeout`        | 30 seconds             | [Longest time](#time-limits) one request may take                         |
| `withMaxInFlightRequests`   | `0`, no limit          | Requests in progress at the same time                                     |
| `withMaxInFlightBytes`      | 1/30 of the heap       | Bytes of requests in progress at the same time, or `0` for no limit       |
| `withRetryAfter`            | Absent                 | How long a sender refused by those two limits is told to wait             |

This receiver limits concurrent work and tells senders how long to wait when it is at capacity:

```java
import dev.nthings.otlp4j.transport.OtlpReceiver;
import java.time.Duration;

var receiver = OtlpReceiver.grpc()
        .withBindHost("0.0.0.0")
        .withMaxInFlightRequests(64)
        .withMaxInFlightBytes(32L * 1024 * 1024)
        .withRetryAfter(Duration.ofSeconds(1));
```

Register it in a [gateway](gateways.md#receive-and-forward-otlp), or open it [without one](transport.md#use-a-client-or-server-without-a-gateway).

## Admission and size limits

`withMaxInFlightRequests` and `withMaxInFlightBytes` protect the process from more work than it can handle. A request beyond them is refused before it is decoded, and its sender may try again. A request that is alone in the receiver is always admitted, even when it is larger than the limit in bytes, as long as it is not larger than one request may be.

A request counts from its first bytes until it is answered. Each part of it takes room as it arrives, and the request is refused at the part that finds none. A slow sender therefore keeps its room until the [time limit](#time-limits). The limits do not cover the telemetry in an [exporter queue](queues.md#memory).

The receiver decompresses gzip requests without any setting, and 64 KiB of gzip can expand to 64 MiB. The limit in bytes therefore also applies to the decompressed request, and the receiver stops decompressing once it is reached. The receiver does not compress its responses.

**Choosing the limit in bytes.** A request that the pipeline passes on unchanged takes little more heap than its own size. One that is decoded, changed, and encoded again takes about four times its size, or up to seven times when it consists of many small metric points. The default, 1/30 of the maximum heap, keeps all requests together below a quarter of it even in the worst case:

| Maximum heap | Default limit |
| ------------ | ------------- |
| 160 MiB      | 5 MiB         |
| 512 MiB      | 17 MiB        |
| 4 GiB        | 137 MiB       |

Raise the limit when senders are refused often and the heap has room to spare. Lower it when the heap also holds large queues in memory. When one request can take a large part of the heap, lower `withMaxRequestBytes` as well, because a request that is alone may pass the limit.

## Time limits

`withRequestTimeout` keeps a client from holding a request open indefinitely:

| Protocol | Limit                                                                                             |
| -------- | ------------------------------------------------------------------------------------------------- |
| gRPC     | The client's `grpc-timeout`, or the request timeout when that is shorter or the client sends none |
| HTTP     | The request timeout for the request to arrive, then again for it to be processed                  |

The consumer sees the limit on processing through `ConsumeContext.deadline()`. When a request outlasts it, the receiver interrupts the consumer and tells the client to [try again](#responses). It also interrupts the consumer when the client disconnects. An HTTP client whose request takes too long to arrive is disconnected, and so is one that sends nothing for 60 seconds.

## HTTP content types

The `Content-Type` of a request selects its encoding: `application/x-protobuf` or `application/json`. A request without that header is read as protobuf. The receiver answers in the encoding of the request, errors included. It rejects any other content type with `415` and any method but `POST` with `405`.

## OTLP/JSON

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

| Value                        | Written as                                              |
| ---------------------------- | ------------------------------------------------------- |
| Field names                  | lowerCamelCase only. Any other name is an unknown field |
| Trace, span, and profile ids | Hexadecimal, in either case                             |
| Other bytes                  | Base64                                                  |
| Enums                        | The number. A name is refused with `400`                |
| 64-bit integers              | A string or a number                                    |
| `NaN` and infinite doubles   | The strings `"NaN"`, `"Infinity"`, and `"-Infinity"`    |

The receiver ignores unknown fields, so an exporter cannot forward them. Binary protobuf keeps them. The receiver translates JSON to protobuf before it dispatches the request, and everything after that point is the same for both encodings. The [size and admission limits](#admission-and-size-limits) in bytes count the JSON text, which is about twice as long as the same request in protobuf.

The receiver sends no CORS headers. A web page served from another origin needs a proxy that adds them.

## Responses

The receiver turns the [result](delivery.md#submission-results) of a request into the answer to its sender. "At capacity" is a refusal by the receiver itself. A refusal by a component, such as a full queue, is a whole-payload rejection.

| Outcome                                                 | HTTP                                 | gRPC                                |
| ------------------------------------------------------- | ------------------------------------ | ----------------------------------- |
| Accepted                                                | `200`, OTLP response                 | `OK`, OTLP response                 |
| Partial                                                 | `200`, OTLP partial-success response | `OK`, OTLP partial-success response |
| Retryable whole-payload rejection                       | `503`                                | `UNAVAILABLE`                       |
| Malformed request, or content a component cannot decode | `400`                                | `INVALID_ARGUMENT`                  |
| Other permanent whole-payload rejection                 | `500`                                | `INTERNAL`                          |
| Failure no component classified, such as no memory left | `503`                                | `UNAVAILABLE`                       |
| Receiver at capacity                                    | `429`                                | `UNAVAILABLE`                       |
| Request exceeds decoded-message cap                     | `413`                                | `RESOURCE_EXHAUSTED`                |
| Request outlasts its [time limit](#time-limits)         | `503`                                | `DEADLINE_EXCEEDED`                 |

What an upstream sender sees of a downstream failure depends on the exporter:

| Exporter         | Downstream failure                                        | Sender sees                              |
| ---------------- | --------------------------------------------------------- | ---------------------------------------- |
| Queued (default) | Any; the queue redelivers and reports losses              | `200` / `OK` once queued                 |
| Queued (default) | Queue full or stopping                                    | `503` / `UNAVAILABLE`                    |
| `withoutQueue()` | Retryable status, refused connection, or expired deadline | `503` / `UNAVAILABLE` with the wait hint |
| `withoutQueue()` | Permanent rejection                                       | `500` / `INTERNAL`                       |

The exact downstream status is not forwarded. When available, rejection wait hints become HTTP `Retry-After` or gRPC retry trailers. Wire retry decisions and hint precedence are specified in [Exporting OTLP](exporting.md#retries-and-time-budgets).
