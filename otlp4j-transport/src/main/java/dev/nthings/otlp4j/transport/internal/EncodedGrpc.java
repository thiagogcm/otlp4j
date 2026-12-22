package dev.nthings.otlp4j.transport.internal;

import io.grpc.Compressor;
import io.grpc.MethodDescriptor;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.OutputStream;

/// Lets a gRPC call carry a request message that [RequestEncoder] already encoded, so that the
/// connection's event loop only copies bytes.
final class EncodedGrpc {

    /// Announces a gzip message without compressing it: `grpc-encoding: gzip` goes on the call and the
    /// compressed flag on the message, over bytes that are gzip already.
    static final Compressor GZIP_ENCODED = new Compressor() {
        @Override
        public String getMessageEncoding() {
            return "gzip";
        }

        @Override
        public OutputStream compress(OutputStream os) {
            return os;
        }
    };

    private static final MethodDescriptor.Marshaller<byte[]> ENCODED_REQUEST = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(byte[] encoded) {
            return new ByteArrayInputStream(encoded);
        }

        @Override
        public byte[] parse(InputStream stream) {
            throw new UnsupportedOperationException("a client does not parse its requests");
        }
    };

    private EncodedGrpc() {}

    /// The same RPC as `method`, taking the encoded request message in place of the message.
    ///
    /// @param method the generated method descriptor
    /// @param <RESP> the response message
    /// @return the descriptor to call with encoded bytes
    static <RESP> MethodDescriptor<byte[], RESP> method(MethodDescriptor<?, RESP> method) {
        return method.toBuilder(ENCODED_REQUEST, method.getResponseMarshaller()).build();
    }
}
