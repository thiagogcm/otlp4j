package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.ExportResponses;
import dev.nthings.otlp4j.codec.InvalidMessageException;
import dev.nthings.otlp4j.codec.WireBytes;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.internal.protocol.GrpcMethods;
import dev.nthings.otlp4j.transport.internal.protocol.MetadataKeys;
import dev.nthings.otlp4j.transport.internal.protocol.NettyTls;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.Compressor;
import io.grpc.CompressorRegistry;
import io.grpc.ConnectivityState;
import io.grpc.Drainable;
import io.grpc.KnownLength;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/// OTLP/gRPC on a grpc-java channel, whose one connection carries every request.
final class GrpcWire implements Wire {

    private static final MethodDescriptor.Marshaller<WireBytes> REQUEST = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(WireBytes encoded) {
            return new Message(encoded);
        }

        @Override
        public WireBytes parse(InputStream stream) {
            throw new UnsupportedOperationException("a client does not receive requests");
        }
    };

    private static final MethodDescriptor.Marshaller<byte[]> RESPONSE = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] encoded) {
            throw new UnsupportedOperationException("a client does not send responses");
        }

        @Override
        public byte[] parse(InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    };

    /// A message that grpc-java writes to the connection in one piece, and not through a small buffer.
    private static final class Message extends ByteArrayInputStream implements Drainable, KnownLength {

        Message(WireBytes encoded) {
            super(encoded.array(), encoded.offset(), encoded.size());
        }

        @Override
        public int drainTo(OutputStream target) throws IOException {
            var length = available();
            target.write(buf, pos, length);
            pos = count;
            return length;
        }
    }

    /// Announces gzip and passes the bytes through, because [RequestEncoder] has compressed them.
    private static final Compressor GZIP_ENCODED = new Compressor() {
        @Override
        public String getMessageEncoding() {
            return "gzip";
        }

        @Override
        public OutputStream compress(OutputStream out) {
            return out;
        }
    };

    private static final byte[] EMPTY_RESPONSE = {};

    private final ManagedChannel channel;
    private final ConnectionWatch watch;
    private final Map<Signal<?>, MethodDescriptor<WireBytes, byte[]>> methods = new HashMap<>();
    private final MetadataKeys keys;
    private final CallOptions options;
    private final boolean respectHints;

    GrpcWire(ExporterSettings settings) {
        var tls = NettyTls.client(settings.tls(), GrpcSslContexts::configure);
        var compressors = CompressorRegistry.newEmptyInstance();
        compressors.register(GZIP_ENCODED);
        var builder = NettyChannelBuilder.forAddress(settings.host(), settings.port())
                .userAgent(USER_AGENT)
                .maxInboundMessageSize(Math.toIntExact(settings.maxResponseBytes()))
                .compressorRegistry(compressors)
                .idleTimeout(IDLE_LIMIT.toSeconds(), TimeUnit.SECONDS)
                // Connect to the endpoint itself, as OTLP/HTTP does, and not to a proxy the JVM names.
                .proxyDetector(_ -> null)
                // ExportDelivery retries for both protocols.
                .disableRetry()
                // The callbacks never block, so they can run on the connection's event loop.
                .directExecutor();
        channel = (tls == null ? builder.usePlaintext() : builder.sslContext(tls)).build();
        // Attempts still in flight stay on the old connection, which closes after the last of them.
        watch = new ConnectionWatch(channel::enterIdle, System::nanoTime);
        var configured = new HashSet<>(settings.headers().keySet());
        configured.addAll(settings.forwardedHeaders());
        keys = new MetadataKeys(configured);
        options = settings.compression() == Compression.GZIP
                ? CallOptions.DEFAULT.withCompression(GZIP_ENCODED.getMessageEncoding())
                : CallOptions.DEFAULT;
        respectHints = settings.retry().respectServerRetryAfter();
        Signal.values().forEach(signal -> methods.put(signal, GrpcMethods.export(signal, REQUEST, RESPONSE)));
    }

    @Override
    public Outcome send(Request request, Duration timeout) throws InterruptedException {
        // The headers are the caller's, so a bad one must fail before the call exists.
        var headers = metadata(request.headers());
        // After a failed connection the channel waits up to two minutes before it tries another, and
        // fails every call meanwhile. The exporter paces its attempts already, so each of them starts
        // a connection for the next one to use.
        if (channel.getState(false) == ConnectivityState.TRANSIENT_FAILURE) {
            channel.resetConnectBackoff();
        }
        var attempt = watch.attempt();
        var call = channel.newCall(methods.get(request.signal()),
                attempt.traced(options.withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS)));
        var outcome = new CompletableFuture<Outcome>();
        call.start(new ClientCall.Listener<>() {

            private byte[] response = EMPTY_RESPONSE;

            @Override
            public void onMessage(byte[] message) {
                response = message;
            }

            @Override
            public void onClose(Status status, Metadata trailers) {
                if (status.getCode() == Status.Code.DEADLINE_EXCEEDED) {
                    // Before the outcome, so that the next attempt gets the new connection.
                    attempt.timedOut();
                }
                outcome.complete(status.isOk() ? settled(request, response) : failed(status, trailers));
            }
        }, headers);
        call.request(1);
        call.sendMessage(request.body());
        call.halfClose();
        try {
            return outcome.get();
        } catch (InterruptedException abandoned) {
            call.cancel("the export was abandoned", null);
            throw abandoned;
        } catch (ExecutionException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static Outcome settled(Request request, byte[] response) {
        try {
            return new Outcome.Settled(ExportResponses.decode(response));
        } catch (InvalidMessageException e) {
            // The endpoint has the data, so another attempt would only duplicate it.
            return new Outcome.Failed(RetryRules.Decision.PERMANENT,
                    "OTLP/gRPC export returned an unreadable response: " + e.getMessage(), e);
        }
    }

    private Outcome failed(Status status, Metadata trailers) {
        // A failure on this side of the connection says what happened in its cause, such as a refused
        // connection. A server's status has only a description.
        var reason = status.getCause() != null ? status.getCause().toString() : status.getDescription();
        return new Outcome.Failed(
                RetryRules.grpc(status, trailers, respectHints),
                "OTLP/gRPC export failed: " + status.getCode() + (reason == null ? "" : " - " + reason),
                status.asRuntimeException(trailers));
    }

    private Metadata metadata(Map<String, List<String>> headers) {
        var metadata = new Metadata();
        headers.forEach((name, values) -> {
            var key = keys.of(name);
            values.forEach(value -> metadata.put(key, value));
        });
        return metadata;
    }

    @Override
    public void close(TimeBudget budget) throws InterruptedException {
        channel.shutdownNow().awaitTermination(budget.remainingNanos(), TimeUnit.NANOSECONDS);
    }
}
