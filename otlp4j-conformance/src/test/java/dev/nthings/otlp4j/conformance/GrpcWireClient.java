package dev.nthings.otlp4j.conformance;

import io.grpc.CallOptions;
import io.grpc.ClientInterceptors;
import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor.Marshaller;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;

/// An OTLP/gRPC sender that shares no code with otlp4j: grpc-java and the generated services.
final class GrpcWireClient implements AutoCloseable {

    /// How a call ended.
    ///
    /// @param response the message of a call that ended `OK`, empty for any other
    record Answer(Status status, Metadata trailers, byte[] response) {

        Status.Code code() {
            return status.getCode();
        }

        /// The wait that the server asks for, in milliseconds.
        @Nullable String pushback() {
            return trailers.get(PUSHBACK);
        }
    }

    private static final Metadata.Key<String> PUSHBACK = key("grpc-retry-pushback-ms");

    /// Passes messages on as they are on the wire.
    private static final Marshaller<byte[]> BYTES = new Marshaller<>() {
        @Override
        public InputStream stream(byte[] message) {
            return new ByteArrayInputStream(message);
        }

        @Override
        public byte[] parse(InputStream message) {
            try {
                return message.readAllBytes();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    };

    private final ManagedChannel channel;

    GrpcWireClient(int port, ClientTls tls) {
        channel = Grpc.newChannelBuilderForAddress("127.0.0.1", port, tls.channelCredentials()).build();
    }

    /// Sends a valid request.
    Answer export(WireSignal signal) {
        return export(signal, signal.request(), new Metadata(), CallOptions.DEFAULT);
    }

    Answer export(WireSignal signal, byte[] request, Metadata metadata, CallOptions options) {
        var method = signal.grpcMethod().toBuilder(BYTES, BYTES).build();
        var withMetadata = ClientInterceptors.intercept(
                channel, MetadataUtils.newAttachHeadersInterceptor(metadata));
        try {
            var response = ClientCalls.blockingUnaryCall(withMetadata, method, options, request);
            return new Answer(Status.OK, new Metadata(), response);
        } catch (StatusRuntimeException e) {
            var trailers = e.getTrailers() == null ? new Metadata() : e.getTrailers();
            return new Answer(e.getStatus(), trailers, new byte[0]);
        }
    }

    /// Metadata with one entry under `name` for each of `values`.
    static Metadata metadata(String name, String... values) {
        var metadata = new Metadata();
        for (var value : values) {
            metadata.put(key(name), value);
        }
        return metadata;
    }

    private static Metadata.Key<String> key(String name) {
        return Metadata.Key.of(name, Metadata.ASCII_STRING_MARSHALLER);
    }

    @Override
    public void close() {
        channel.shutdownNow();
        try {
            channel.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
