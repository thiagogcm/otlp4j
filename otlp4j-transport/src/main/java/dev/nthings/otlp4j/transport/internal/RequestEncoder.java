package dev.nthings.otlp4j.transport.internal;

import com.google.protobuf.MessageLite;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.zip.GZIPOutputStream;

/// Turns an OTLP export request into the exact bytes one wire request carries, on the calling thread.
///
/// Armeria serializes and compresses a gRPC message on the connection's event loop, and every export to
/// an endpoint shares one connection, so leaving that work to it would run all of an endpoint's gzip on
/// a single thread and stall the connection's other requests meanwhile. Doing it here lets exports
/// prepare their requests in parallel, on the caller or on a delivery queue's worker.
final class RequestEncoder {

    private static final int GZIP_BUFFER_BYTES = 8 * 1024;

    private final long maxRequestBytes;
    private final boolean gzip;

    /// @param maxRequestBytes the cap on one request, applied before and after compression
    /// @param gzip            whether to compress the request
    RequestEncoder(long maxRequestBytes, boolean gzip) {
        this.maxRequestBytes = maxRequestBytes;
        this.gzip = gzip;
    }

    /// Serializes `request`, compressing it when this encoder does.
    ///
    /// @param request the request to encode
    /// @return the bytes to send
    /// @throws IllegalArgumentException if the request exceeds the cap before or after compression
    byte[] encode(MessageLite request) {
        requireWithinCap(request.getSerializedSize());
        if (!gzip) {
            return request.toByteArray();
        }
        var out = new ByteArrayOutputStream(GZIP_BUFFER_BYTES);
        try (var compressed = new GZIPOutputStream(out, GZIP_BUFFER_BYTES)) {
            request.writeTo(compressed);
        } catch (IOException e) {
            throw new UncheckedIOException("failed to compress the OTLP request", e);
        }
        requireWithinCap(out.size());
        return out.toByteArray();
    }

    private void requireWithinCap(int size) {
        if (size > maxRequestBytes) {
            throw new IllegalArgumentException("OTLP request exceeds maxRequestBytes=" + maxRequestBytes);
        }
    }
}
