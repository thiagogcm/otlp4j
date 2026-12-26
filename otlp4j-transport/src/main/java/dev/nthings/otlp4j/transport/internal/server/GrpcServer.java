package dev.nthings.otlp4j.transport.internal.server;

import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.transport.internal.protocol.GrpcMethods;
import dev.nthings.otlp4j.transport.internal.protocol.GrpcPushback;
import dev.nthings.otlp4j.transport.internal.protocol.GzipDecoder;
import dev.nthings.otlp4j.transport.internal.protocol.MetadataKeys;
import dev.nthings.otlp4j.transport.internal.protocol.NettyTls;
import dev.nthings.otlp4j.transport.internal.server.ExportEndpoint.Reply;
import io.grpc.Codec;
import io.grpc.Context;
import io.grpc.Decompressor;
import io.grpc.DecompressorRegistry;
import io.grpc.KnownLength;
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
import java.util.concurrent.CompletionStage;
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
/// grpc-java itself answers `RESOURCE_EXHAUSTED` to an oversized message. A call that finds no room for its message
/// ends while the message is still arriving. Requests run on virtual threads, so neither a blocking consumer nor a
/// large parse holds up a connection's event loop.
final class GrpcServer implements WireServer {

    private static final Logger log = LoggerFactory.getLogger(GrpcServer.class);

    /// Leaves the message unread, as a stream that decompresses it. The call reads it as far as there is room, and
    /// knows the status for a failure, which grpc-java would turn into `UNKNOWN` here.
    private static final MethodDescriptor.Marshaller<InputStream> REQUEST = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(InputStream message) {
            throw new UnsupportedOperationException("a server does not send requests");
        }

        @Override
        public InputStream parse(InputStream message) {
            return message;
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

    private static final Decompressor GZIP = new Decompressor() {
        @Override
        public String getMessageEncoding() {
            return "gzip";
        }

        @Override
        public InputStream decompress(InputStream message) {
            return new GzipDecoder(message);
        }
    };

    private final Server server;

    GrpcServer(ReceiverSettings settings, List<ExportEndpoint<?>> endpoints) {
        var builder = NettyServerBuilder.forAddress(WireServer.bindAddress(settings))
                .maxInboundMessageSize(settings.maxRequestBytes())
                .decompressorRegistry(DecompressorRegistry.emptyInstance()
                        .with(GZIP, true)
                        .with(Codec.Identity.NONE, false))
                .addStreamTracerFactory(GrpcArrival.FACTORY)
                .executor(Executors.newThreadPerTaskExecutor(
                        Thread.ofVirtual().name("otlp-grpc-request").factory()));
        var tls = NettyTls.server(settings.tls(), settings.clientAuth(), GrpcSslContexts::configure);
        if (tls != null) {
            builder.sslContext(tls);
        }
        for (var endpoint : endpoints) {
            var method = GrpcMethods.export(endpoint.signal(), REQUEST, RESPONSE);
            builder.addService(ServerServiceDefinition.builder(method.getServiceName())
                    .addMethod(method, new Exports(endpoint, settings.requestTimeout(), settings.maxRequestBytes()))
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

        void send(ServerCall<InputStream, byte[]> call) {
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
    private record Exports(ExportEndpoint<?> endpoint, Duration maxTimeout, int maxRequestBytes)
            implements ServerCallHandler<InputStream, byte[]> {

        @Override
        public ServerCall.Listener<InputStream> startCall(
                ServerCall<InputStream, byte[]> call, Metadata metadata) {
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
            // `onCancel` would come only after `onMessage` returns, which waits for the consumer.
            Context.current().addListener(_ -> answer.cancel(false), Runnable::run);
            AdmissionControl.Permit permit;
            try {
                permit = endpoint.admit();
            } catch (AtCapacityException e) {
                answer.complete(Answer.of(endpoint.atCapacity()));
                return new ServerCall.Listener<>() {};
            }
            GrpcArrival.current().onBytes(received -> {
                try {
                    permit.reserveAhead(received, Long.MAX_VALUE);
                } catch (AtCapacityException e) {
                    answer.complete(Answer.of(endpoint.atCapacity()));
                }
            });
            // One more than an export call carries, so that grpc-java sees a second one and ends the call.
            call.request(2);
            return new ServerCall.Listener<>() {

                /// Comes once the client has sent all of the call.
                @Override
                public void onMessage(InputStream message) {
                    if (!answer.isDone()) {
                        answer.complete(serve(message, headers, permit, budget, abandoned));
                    }
                }

                @Override
                public void onHalfClose() {
                    // A message has settled the answer by now.
                    answer.complete(Answer.error(
                            Status.INVALID_ARGUMENT.withDescription("the export call carried no message")));
                }

                // One of these two ends every call, also one whose message never came.

                @Override
                public void onComplete() {
                    permit.close();
                }

                @Override
                public void onCancel() {
                    permit.close();
                }
            };
        }

        /// Reads the message, as far as the receiver has room, and has the endpoint serve it.
        private Answer serve(InputStream message, Map<String, List<String>> headers, AdmissionControl.Permit permit,
                Duration budget, CompletionStage<?> abandoned) {
            try (permit) {
                byte[] body;
                try (message) {
                    // Only a message that is not compressed knows its length.
                    body = BodyReader.read(
                            message, permit, message instanceof KnownLength ? message.available() : 0, maxRequestBytes);
                }
                return Answer.of(endpoint.serve(headers, body, WireEncoding.PROTOBUF, budget, abandoned));
            } catch (AtCapacityException e) {
                return Answer.of(endpoint.atCapacity());
            } catch (StatusRuntimeException e) {
                // The message is larger than one may be.
                return Answer.error(e.getStatus());
            } catch (IOException e) {
                return Answer.error(Status.INVALID_ARGUMENT
                        .withDescription("could not read the request message: " + e.getMessage())
                        .withCause(e));
            } catch (Error failure) {
                return Answer.of(endpoint.failed(failure));
            }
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
                    var values = new ArrayList<String>(1);
                    metadata.getAll(MetadataKeys.common().of(name)).forEach(values::add);
                    headers.put(name, List.copyOf(values));
                }
            }
            return headers;
        }
    }
}
