package dev.nthings.otlp4j.transport.internal.client;

import dev.nthings.otlp4j.codec.WireBytes;
import dev.nthings.otlp4j.transport.Compression;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.zip.GZIPOutputStream;

/// Turns an encoded export request into the bytes a wire request carries. It runs on the exporting thread
/// and not on a connection's event loop, where compressing would hold up the other requests, and once per
/// export: every retry sends the same bytes.
final class RequestEncoder {

    private static final int GZIP_BUFFER_BYTES = 8 * 1024;

    private final long maxRequestBytes;
    private final boolean gzip;

    RequestEncoder(ExporterSettings settings) {
        this.maxRequestBytes = settings.maxRequestBytes();
        this.gzip = settings.compression() == Compression.GZIP;
    }

    /// @throws IllegalArgumentException if the request exceeds the cap before or after compression
    WireBytes encode(WireBytes request) {
        requireWithinCap(request.size());
        if (!gzip) {
            return request;
        }
        var out = new ByteArrayOutputStream(GZIP_BUFFER_BYTES);
        try (var compressed = new GZIPOutputStream(out, GZIP_BUFFER_BYTES)) {
            compressed.write(request.array(), request.offset(), request.size());
        } catch (IOException e) {
            throw new UncheckedIOException("failed to compress the OTLP request", e);
        }
        requireWithinCap(out.size());
        return WireBytes.of(out.toByteArray());
    }

    private void requireWithinCap(int size) {
        if (size > maxRequestBytes) {
            throw new IllegalArgumentException("OTLP request exceeds maxRequestBytes=" + maxRequestBytes);
        }
    }
}
