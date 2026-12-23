package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.internal.protocol.GrpcMethods;
import dev.nthings.otlp4j.transport.internal.protocol.GrpcPushback;
import dev.nthings.otlp4j.transport.internal.protocol.NettyTls;
import dev.nthings.otlp4j.transport.internal.server.ExportEndpoint.Reply;
import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyServerBuilder;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// OTLP/gRPC on grpc-java's Netty server.
///
/// | Reply | gRPC status |
/// | --- | --- |
/// | [Reply.Answered] | `OK` |
/// | [Reply.AtCapacity] | `UNAVAILABLE`, with the pushback trailers of [GrpcPushback] |
/// | [Reply.Malformed], or a profiles version this server cannot read | `INVALID_ARGUMENT` |
/// | [Reply.Refused] | `UNAVAILABLE` with pushback when retryable, else `INVALID_ARGUMENT` or `INTERNAL` |
/// | None within the time limit | `DEADLINE_EXCEEDED` |
///
/// grpc-java itself answers `RESOURCE_EXHAUSTED` to an oversized message. Requests run on virtual
/// threads, so neither a blocking consumer nor a large parse holds up a connection's event loop.
final class GrpcServer implements WireServer {

    private static final Logger log = LoggerFactory.getLogger(GrpcServer.class);

    /// A decompressed request message, or why it could not be read. grpc-java turns an exception from a
    /// marshaller into `UNKNOWN`, so the failure travels to the call, which knows the status for it.
    private record Body(byte[] bytes, @Nullable Status failure) {}

    private static final MethodDescriptor.Marshaller<Body> REQUEST = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(Body body) {
            throw new UnsupportedOperationException("a server does not send requests");
        }

        @Override
        public Body parse(InputStream stream) {
            try {
                return new Body(stream.readAllBytes(), null);
            } catch (StatusRuntimeException e) {
                return new Body(new byte[0], e.getStatus());
            } catch (IOException | RuntimeException e) {
                return new Body(new byte[0], Status.INVALID_ARGUMENT
                        .withDescription("could not read the request message: " + e.getMessage())
                        .withCause(e));
            }
        }
    };

    private static final MethodDescriptor.Marshaller<byte[]> RESPONSE = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] encoded) {
            return new ByteArrayInputStream(encoded);
        }

        @Override
        public byte[] parse(InputStream stream) {
            throw new UnsupportedOperationException("a server does not receive responses");
        }
    };

    private final Server server;

    GrpcServer(OtlpReceiverConfig config, List<ExportEndpoint<?>> endpoints) {
        var builder = NettyServerBuilder.forAddress(WireServer.bindAddress(config))
                .maxInboundMessageSize(config.maxInboundMessageSizeBytes())
                .executor(Executors.newThreadPerTaskExecutor(
                        Thread.ofVirtual().name("otlp-grpc-request").factory()));
        var tls = NettyTls.server(config.tls(), config.clientAuth(), GrpcSslContexts::configure);
        if (tls != null) {
            builder.sslContext(tls);
        }
        for (var endpoint : endpoints) {
            var method = GrpcMethods.export(endpoint.signal(), REQUEST, RESPONSE);
            builder.addService(ServerServiceDefinition.builder(method.getServiceName())
                    .addMethod(method, new Exports(endpoint, config.maxClientTimeout()))
                    .build());
        }
        server = builder.build();
    }

    @Override
    public void start() throws IOException {
        server.start();
    }

    @Override
    public int port() {
        return server.getPort();
    }

    @Override
    public void stop(Duration limit) throws InterruptedException {
        if (!server.shutdown().awaitTermination(limit.toNanos(), TimeUnit.NANOSECONDS)) {
            server.shutdownNow().awaitTermination();
        }
    }

    /// How a call ends: with a response, or with an error status and its trailers.
    private record Answer(byte @Nullable [] response, Status status, Metadata trailers) {

        static Answer error(Status status) {
            return new Answer(null, status, new Metadata());
        }

        static Answer of(Reply reply) {
            return switch (reply) {
                case Reply.Answered(var response) -> new Answer(response, Status.OK, new Metadata());
                case Reply.AtCapacity(var retryAfter) -> new Answer(null,
                        Status.UNAVAILABLE.withDescription("receiver at capacity"),
                        GrpcPushback.trailers(retryAfter));
                case Reply.Malformed(var message) -> error(Status.INVALID_ARGUMENT.withDescription(message));
                case Reply.Refused refused -> new Answer(null,
                        status(refused).withDescription(refused.rejection().message()),
                        GrpcPushback.trailers(refused.rejection().retryAfter()));
            };
        }

        private static Status status(Reply.Refused refused) {
            if (refused.rejection().isRetryable()) {
                return Status.UNAVAILABLE;
            }
            return refused.blamesRequest() ? Status.INVALID_ARGUMENT : Status.INTERNAL;
        }

        void send(ServerCall<Body, byte[]> call) {
            if (response != null) {
                call.sendHeaders(new Metadata());
                call.sendMessage(response);
            } else {
                log.debug("ending an OTLP/gRPC call with {}", status);
            }
            call.close(status, trailers);
        }
    }

    /// Runs the export calls of one signal.
    private record Exports(ExportEndpoint<?> endpoint, Duration maxTimeout)
            implements ServerCallHandler<Body, byte[]> {

        @Override
        public ServerCall.Listener<Body> startCall(ServerCall<Body, byte[]> call, Metadata metadata) {
            var headers = headers(metadata);
            var refusal = endpoint.refusal(headers);
            if (refusal != null) {
                Answer.error(Status.INVALID_ARGUMENT.withDescription(refusal)).send(call);
                return new ServerCall.Listener<>() {};
            }
            var budget = budget();
            // A call ends once: by the endpoint's reply, by the time limit, or by the client going away.
            // They race on different threads, so each only tries to settle `answer`, and what settles it
            // is the one thing that ends the call.
            var answer = new CompletableFuture<Answer>();
            var abandoned = new CompletableFuture<Void>();
            answer.orTimeout(budget.toNanos(), TimeUnit.NANOSECONDS).whenComplete((settled, _) -> {
                if (settled != null) {
                    settled.send(call);
                    return;
                }
                abandoned.complete(null);
                if (!answer.isCancelled()) {
                    Answer.error(Status.DEADLINE_EXCEEDED.withDescription("the request took longer than " + budget))
                            .send(call);
                }
            });
            // `onCancel` would come only after `onHalfClose` returns, which waits for the consumer.
            Context.current().addListener(_ -> answer.cancel(false), Runnable::run);
            // One more than an export call carries, so that a second message shows up as an error.
            call.request(2);
            return new ServerCall.Listener<>() {

                private @Nullable Body body;

                @Override
                public void onMessage(Body message) {
                    if (body != null) {
                        answer.complete(Answer.error(
                                Status.INVALID_ARGUMENT.withDescription("an export call carries one message")));
                    }
                    body = message;
                }

                @Override
                public void onHalfClose() {
                    if (body == null) {
                        answer.complete(Answer.error(
                                Status.INVALID_ARGUMENT.withDescription("the export call carried no message")));
                    } else if (body.failure() != null) {
                        answer.complete(Answer.error(body.failure()));
                    } else if (!answer.isDone()) {
                        answer.complete(Answer.of(
                                endpoint.serve(headers, body.bytes(), WireEncoding.PROTOBUF, budget, abandoned)));
                    }
                }
            };
        }

        /// The time the call may take: the client's deadline, capped at `maxTimeout`, which also applies
        /// to a client that sets none.
        private Duration budget() {
            var deadline = Context.current().getDeadline();
            if (deadline == null) {
                return maxTimeout;
            }
            var remaining = Duration.ofNanos(Math.max(0, deadline.timeRemaining(TimeUnit.NANOSECONDS)));
            return remaining.compareTo(maxTimeout) < 0 ? remaining : maxTimeout;
        }

        private static Map<String, List<String>> headers(Metadata metadata) {
            var headers = new HashMap<String, List<String>>();
            for (var name : metadata.keys()) {
                if (!name.endsWith(Metadata.BINARY_HEADER_SUFFIX)) {
                    var values = new ArrayList<String>();
                    metadata.getAll(Metadata.Key.of(name, Metadata.ASCII_STRING_MARSHALLER)).forEach(values::add);
                    headers.put(name, values);
                }
            }
            return headers;
        }
    }
}
