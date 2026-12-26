package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.zip.CRC32C;
import org.jspecify.annotations.Nullable;

/// How one payload is laid out in a [Segment]: a header, the client metadata, and the encoded payload.
///
/// | Bytes | Field |
/// | --- | --- |
/// | 1 | [#WAITING] or [#FINISHED] |
/// | 4 | length of the metadata |
/// | 4 | length of the payload |
/// | 8 | weight against the queue's capacity |
/// | 8 | item count |
/// | 4 | CRC-32C of the payload |
/// | 4 | CRC-32C of the header after its first byte, and the metadata |
///
/// The first byte is outside the checksum because it is overwritten in place when the queue is finished
/// with the payload. The payload has a checksum of its own so that a restart can index a long backlog
/// without reading it.
///
/// @param payloadLength the length of the encoded payload
/// @param bytes         the weight against the queue's capacity
/// @param items         the item count
/// @param payloadCrc    the checksum of the encoded payload
record SegmentRecord(int payloadLength, long bytes, long items, int payloadCrc) {

    static final byte WAITING = 1;
    static final byte FINISHED = 2;

    /// The header before its own checksum.
    private static final int CHECKED = 1 + 4 + 4 + 8 + 8 + 4;
    static final int HEADER_LENGTH = CHECKED + 4;

    private static final byte[] NO_METADATA = new byte[0];

    /// A record that is not written yet. Its payload stays where it is, because a copy would take as much memory again.
    ///
    /// @param record  what the header says
    /// @param head    the header and the metadata
    /// @param payload a buffer over an array, with the encoded payload in what remains of it
    record Unwritten(SegmentRecord record, byte[] head, ByteBuffer payload) {

        void writeTo(RandomAccessFile file) throws IOException {
            file.write(head);
            file.write(payload.array(), payload.arrayOffset() + payload.position(), payload.remaining());
        }

        long length() {
            return (long) head.length + payload.remaining();
        }
    }

    /// Builds the record of a waiting payload.
    static Unwritten encode(byte[] metadata, ByteBuffer payload, long bytes, long items) {
        var data = payload.hasArray()
                ? payload
                : ByteBuffer.allocate(payload.remaining()).put(payload.duplicate()).flip();
        var crc = new CRC32C();
        crc.update(data.array(), data.arrayOffset() + data.position(), data.remaining());
        var record = new SegmentRecord(data.remaining(), bytes, items, (int) crc.getValue());
        var head = ByteBuffer.allocate(Math.addExact(HEADER_LENGTH, metadata.length))
                .put(WAITING)
                .putInt(metadata.length)
                .putInt(record.payloadLength)
                .putLong(bytes)
                .putLong(items)
                .putInt(record.payloadCrc);
        crc.reset();
        head.putInt(headerCrc(crc, head.array(), metadata)).put(metadata);
        return new Unwritten(record, head.array(), data);
    }

    /// The metadata length a header states, which is not yet known to be true.
    static int metadataLength(byte[] header) {
        return ByteBuffer.wrap(header).getInt(1);
    }

    /// Reads a header an earlier run wrote, or returns null when it and its metadata are not what was
    /// written.
    static @Nullable SegmentRecord decode(byte[] header, byte[] metadata) {
        var in = ByteBuffer.wrap(header).position(1 + 4);
        var record = new SegmentRecord(in.getInt(), in.getLong(), in.getLong(), in.getInt());
        return in.getInt() == headerCrc(new CRC32C(), header, metadata) ? record : null;
    }

    /// Whether `payload` is what the record was built from.
    boolean isIntact(byte[] payload) {
        var crc = new CRC32C();
        crc.update(payload);
        return (int) crc.getValue() == payloadCrc;
    }

    private static int headerCrc(CRC32C crc, byte[] header, byte[] metadata) {
        crc.update(header, 1, CHECKED - 1);
        crc.update(metadata);
        return (int) crc.getValue();
    }

    /// Encodes the client headers.
    static byte[] encodeMetadata(ClientMetadata metadata) {
        if (metadata.headers().isEmpty()) {
            return NO_METADATA;
        }
        var strings = new ArrayList<byte[]>();
        var length = 0;
        for (var header : metadata.headers().entrySet()) {
            strings.add(header.getKey().getBytes(StandardCharsets.UTF_8));
            header.getValue().forEach(value -> strings.add(value.getBytes(StandardCharsets.UTF_8)));
            length += 4;
        }
        for (var string : strings) {
            length = Math.addExact(length, 4 + string.length);
        }
        var out = ByteBuffer.allocate(length);
        var next = strings.iterator();
        for (var header : metadata.headers().entrySet()) {
            put(out, next.next());
            out.putInt(header.getValue().size());
            for (var i = 0; i < header.getValue().size(); i++) {
                put(out, next.next());
            }
        }
        return out.array();
    }

    static ClientMetadata decodeMetadata(byte[] metadata) {
        if (metadata.length == 0) {
            return ClientMetadata.empty();
        }
        var in = ByteBuffer.wrap(metadata);
        var headers = new HashMap<String, List<String>>();
        while (in.hasRemaining()) {
            var name = string(in);
            var values = new ArrayList<String>();
            for (var remaining = in.getInt(); remaining > 0; remaining--) {
                values.add(string(in));
            }
            headers.put(name, values);
        }
        return new ClientMetadata(headers);
    }

    private static void put(ByteBuffer out, byte[] string) {
        out.putInt(string.length).put(string);
    }

    private static String string(ByteBuffer in) {
        var bytes = new byte[in.getInt()];
        in.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
