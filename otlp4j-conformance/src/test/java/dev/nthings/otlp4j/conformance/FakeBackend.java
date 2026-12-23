package dev.nthings.otlp4j.conformance;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse;
import io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

/// A destination for traces that answers as the test says and notes when each request arrived.
final class FakeBackend implements AutoCloseable {

    /// Answers a request over OTLP/HTTP, or leaves it without an answer.
    @FunctionalInterface
    interface HttpAnswer {

        void to(HttpExchange exchange) throws IOException;

        /// @param headers names and values, in turn
        static HttpAnswer of(int status, byte[] body, String... headers) {
            return exchange -> {
                for (int i = 0; i < headers.length; i += 2) {
                    exchange.getResponseHeaders().add(headers[i], headers[i + 1]);
                }
                exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            };
        }

        /// @param headers names and values, in turn
        static HttpAnswer of(int status, String... headers) {
            return of(status, new byte[0], headers);
        }
    }

    /// Answers a call over OTLP/gRPC, or leaves it without an answer.
    @FunctionalInterface
    interface GrpcAnswer {

        void to(ServerCall<?, ExportTraceServiceResponse> call);

        static GrpcAnswer of(Status status, Metadata trailers) {
            return call -> call.close(status, trailers);
        }

        static GrpcAnswer of(Status status) {
            return of(status, new Metadata());
        }

        /// Sends the response headers first, so that the status arrives apart from them.
        default GrpcAnswer afterHeaders() {
            return call -> {
                call.sendHeaders(new Metadata());
                to(call);
            };
        }
    }

    /// The same answer over either protocol.
    record Answer(HttpAnswer http, GrpcAnswer grpc) {

        static final Answer ACCEPTED = new Answer(HttpAnswer.of(200), call -> {
            call.sendHeaders(new Metadata());
            call.sendMessage(ExportTraceServiceResponse.getDefaultInstance());
            call.close(Status.OK, new Metadata());
        });

        static final Answer UNAVAILABLE = new Answer(HttpAnswer.of(503), GrpcAnswer.of(Status.UNAVAILABLE));

        static final Answer INVALID = new Answer(HttpAnswer.of(400), GrpcAnswer.of(Status.INVALID_ARGUMENT));

        static final Answer NONE = new Answer(_ -> {}, _ -> {});

        /// Unavailable, and asks the sender to wait.
        static Answer unavailableFor(int seconds) {
            var trailers = GrpcWireClient.metadata("grpc-retry-pushback-ms", Integer.toString(seconds * 1000));
            return new Answer(
                    HttpAnswer.of(503, "Retry-After", Integer.toString(seconds)),
                    GrpcAnswer.of(Status.UNAVAILABLE, trailers));
        }
    }

    private static final RetryPolicy ONE_ATTEMPT = new RetryPolicy(1, BackoffPolicy.defaults(), true);

    private final OtlpProtocol protocol;
    private final List<Answer> script;
    private final List<Long> arrivals = new ArrayList<>();
    private final int port;
    private final Runnable stop;

    private FakeBackend(OtlpProtocol protocol, List<Answer> script) {
        this.protocol = protocol;
        this.script = script;
        try {
            if (protocol == OtlpProtocol.HTTP) {
                var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
                server.createContext("/", exchange -> {
                    exchange.getRequestBody().readAllBytes();
                    arrived().http().to(exchange);
                });
                server.start();
                port = server.getAddress().getPort();
                stop = () -> server.stop(0);
            } else {
                var server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                        .addService(ServerServiceDefinition.builder(TraceServiceGrpc.SERVICE_NAME)
                                .addMethod(TraceServiceGrpc.getExportMethod(), (call, _) -> receive(call))
                                .build())
                        .build()
                        .start();
                port = server.getPort();
                stop = server::shutdownNow;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /// Starts a backend on a free port.
    ///
    /// @param script the answers in order, of which the last one repeats
    static FakeBackend start(OtlpProtocol protocol, Answer... script) {
        return new FakeBackend(protocol, List.of(script));
    }

    /// Starts a backend that gives every request the same answer.
    static FakeBackend start(HttpAnswer answer) {
        return start(OtlpProtocol.HTTP, new Answer(answer, Answer.NONE.grpc()));
    }

    /// Starts a backend that gives every call the same answer.
    static FakeBackend start(GrpcAnswer answer) {
        return start(OtlpProtocol.GRPC, new Answer(Answer.NONE.http(), answer));
    }

    /// The configuration of an exporter that sends here and, unless the test changes it, does not retry.
    OtlpExporterConfig.Builder destination() {
        return OtlpExporterConfig.builder()
                .protocol(protocol)
                .endpoint("127.0.0.1", port)
                .retryPolicy(ONE_ATTEMPT);
    }

    synchronized int attempts() {
        return arrivals.size();
    }

    /// The times between the arrivals of one request and the next.
    synchronized List<Duration> gaps() {
        return IntStream.range(1, arrivals.size())
                .mapToObj(i -> Duration.ofNanos(arrivals.get(i) - arrivals.get(i - 1)))
                .toList();
    }

    private ServerCall.Listener<ExportTraceServiceRequest> receive(ServerCall<?, ExportTraceServiceResponse> call) {
        call.request(1);
        return new ServerCall.Listener<>() {
            @Override
            public void onHalfClose() {
                arrived().grpc().to(call);
            }
        };
    }

    private synchronized Answer arrived() {
        arrivals.add(System.nanoTime());
        return script.get(Math.min(arrivals.size(), script.size()) - 1);
    }

    @Override
    public void close() {
        stop.run();
    }
}
