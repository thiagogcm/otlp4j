package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.codec.MessageType.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;

/// Joins messages that were sent in parts.
///
/// Protobuf lets a field that holds one message occur several times, and has a reader take what they contain together
/// for that message. Joining encoded messages by putting one behind the other relies on it. No OTLP sender is known to
/// write such a request, but a sender may. It is rewritten here, so that no other code has to know.
final class MessageParts {

    /// A part of a message, from its first byte up to `to`.
    private record Part(int from, int to) {}

    private final byte[] bytes;
    private final ProtobufWriter out;

    private MessageParts(WireBytes message) {
        this.bytes = message.array();
        this.out = new ProtobufWriter(message.size());
    }

    /// The same message with each message in it in one piece.
    ///
    /// @param message a valid one
    static WireBytes join(WireBytes message, MessageType type) {
        var parts = new MessageParts(message);
        parts.write(List.of(new Part(message.offset(), message.offset() + message.size())), type);
        return parts.out.toWireBytes();
    }

    /// Writes the message that has these parts.
    private void write(List<Part> parts, MessageType type) {
        var messages = messages(parts, type);
        for (var part : parts) {
            var in = reader(part);
            for (var from = in.position(); in.hasMore(); from = in.position()) {
                var tag = in.tag();
                var field = message(type, tag);
                if (field == null) {
                    in.skip(tag);
                    out.raw(bytes, from, in.position());
                    continue;
                }
                var content = content(in);
                if (field.repeated()) {
                    write(field, List.of(content));
                    continue;
                }
                var whole = messages.get(field.number());
                // Written where its last part is, so that it still follows any other choice of a oneof.
                if (whole != null && whole.getLast().equals(content)) {
                    write(field, whole);
                }
            }
        }
    }

    private void write(Field field, List<Part> parts) {
        out.varint(field.tag());
        var start = out.startMessage(1);
        write(parts, field.message());
        out.endMessage(start, 1);
    }

    /// The parts of every message of which there is one, by the number of its field.
    private Map<Integer, List<Part>> messages(List<Part> parts, MessageType type) {
        var messages = new HashMap<Integer, List<Part>>();
        for (var part : parts) {
            var in = reader(part);
            for (var tag = in.tag(); tag != 0; tag = in.tag()) {
                var number = WireType.number(tag);
                var field = type.field(number);
                if (field != null && field.tag() == tag && type.isAlternative(number)) {
                    // Only the last choice counts, and what was there of another is gone for good.
                    messages.keySet().removeIf(other -> other != number && type.isAlternative(other));
                }
                if (message(type, tag) == null || field.repeated()) {
                    in.skip(tag);
                } else {
                    messages.computeIfAbsent(number, _ -> new ArrayList<>()).add(content(in));
                }
            }
        }
        return messages;
    }

    /// The field that a tag belongs to if it holds messages, otherwise null.
    private static @Nullable Field message(MessageType type, int tag) {
        var field = type.field(WireType.number(tag));
        return field != null && field.message() != null && field.tag() == tag ? field : null;
    }

    private static Part content(WireReader in) {
        var outer = in.enter();
        var content = new Part(in.position(), in.position() + in.remaining());
        in.skipRemaining();
        in.leave(outer);
        return content;
    }

    private WireReader reader(Part part) {
        return new WireReader(WireBytes.of(bytes, part.from(), part.to() - part.from()));
    }
}
