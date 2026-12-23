package dev.nthings.otlp4j.transport.internal.client;

import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.zip.GZIPOutputStream;

/// Turns an encoded OTLP export request into the exact bytes one wire request carries, on the calling
/// thread.
///
/// Exports prepare their requests in parallel this way, on the caller or on a delivery queue's worker,
/// and never on a connection's event loop, where the work would stall the connection's other requests.
/// The bytes are prepared once: every retry sends them again as they are.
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

    /// Applies the content encoding to `request`.
    ///
    /// @param request the encoded export request
    /// @return the bytes to send
    /// @throws IllegalArgumentException if the request exceeds the cap before or after compression
    byte[] encode(ByteString request) {
        requireWithinCap(request.size());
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
