package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.WireBytes;
import dev.nthings.otlp4j.transport.Compression;
import dev.nthings.otlp4j.transport.internal.protocol.GzipEncoder;
import org.jspecify.annotations.Nullable;

/// Turns an encoded export request into the bytes a wire request carries. It runs on the exporting thread
/// and not on a connection's event loop, where compressing would hold up the other requests, and once per
/// export: every retry sends the same bytes.
final class RequestEncoder {

    private final long maxRequestBytes;
    /// Null for no compression.
    private final @Nullable GzipEncoder gzip;

    RequestEncoder(ExporterSettings settings) {
        this.maxRequestBytes = settings.maxRequestBytes();
        this.gzip = settings.compression() == Compression.GZIP
                ? new GzipEncoder(settings.compressionLevel())
                : null;
    }

    /// @throws IllegalArgumentException if the request exceeds the cap before or after compression
    WireBytes encode(WireBytes request) {
        requireWithinCap(request.size());
        if (gzip == null) {
            return request;
        }
        var compressed = gzip.encode(request);
        requireWithinCap(compressed.size());
        return compressed;
    }

    private void requireWithinCap(int size) {
        if (size > maxRequestBytes) {
            throw new IllegalArgumentException("OTLP request exceeds maxRequestBytes=" + maxRequestBytes);
        }
    }
}
