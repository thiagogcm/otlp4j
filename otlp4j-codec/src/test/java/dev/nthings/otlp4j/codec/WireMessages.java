package dev.nthings.otlp4j.codec;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor.JavaType;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.random.RandomGenerator;

/// Makes other encodings of a message, valid ones and invalid ones.
final class WireMessages {

    private WireMessages() {}

    /// Changes, removes, repeats or cuts off something.
    static byte[] mutate(byte[] valid, RandomGenerator rng) {
        if (valid.length == 0) {
            return new byte[] {(byte) rng.nextInt()};
        }
        var from = rng.nextInt(valid.length);
        var to = Math.min(valid.length, from + 1 + rng.nextInt(12));
        var before = Arrays.copyOf(valid, from);
        var middle = Arrays.copyOfRange(valid, from, to);
        var after = Arrays.copyOfRange(valid, to, valid.length);
        return switch (rng.nextInt(5)) {
            case 0 -> before;
            case 1 -> join(before, after);
            case 2 -> join(before, middle, middle, after);
            case 3 -> {
                middle[0] ^= (byte) (1 << rng.nextInt(8));
                yield join(before, middle, after);
            }
            default -> {
                rng.nextBytes(middle);
                yield join(before, middle, after);
            }
        };
    }

    /// The same message with every message of which there is one cut into parts, at any depth.
    static byte[] inParts(byte[] message, Descriptor type, RandomGenerator rng) throws IOException {
        var out = new ByteArrayOutputStream();
        for (var field : fields(message)) {
            var in = CodedInputStream.newInstance(field);
            var descriptor = type.findFieldByNumber(in.readTag() >>> 3);
            if (descriptor.getJavaType() != JavaType.MESSAGE) {
                out.write(field);
                continue;
            }
            var content = inParts(in.readByteArray(), descriptor.getMessageType(), rng);
            if (descriptor.isRepeated()) {
                out.write(field(descriptor.getNumber(), content));
                continue;
            }
            var part = new ByteArrayOutputStream();
            for (var inner : fields(content)) {
                if (rng.nextInt(3) == 0) {
                    out.write(field(descriptor.getNumber(), part.toByteArray()));
                    part.reset();
                }
                part.write(inner);
            }
            out.write(field(descriptor.getNumber(), part.toByteArray()));
        }
        return out.toByteArray();
    }

    /// The same message with the numbers of every repeated field written in several pieces: some of them together, others
    /// each on its own.
    static byte[] numbersApart(byte[] message, Descriptor type, RandomGenerator rng) throws IOException {
        var out = new ByteArrayOutputStream();
        for (var field : fields(message)) {
            var in = CodedInputStream.newInstance(field);
            var descriptor = type.findFieldByNumber(in.readTag() >>> 3);
            if (descriptor.getJavaType() == JavaType.MESSAGE) {
                var content = numbersApart(in.readByteArray(), descriptor.getMessageType(), rng);
                out.write(field(descriptor.getNumber(), content));
            } else if (descriptor.isPacked()) {
                var numbers = in.readByteArray();
                var wireType = descriptor.getLiteType().getWireType();
                var pieces = CodedInputStream.newInstance(numbers);
                for (var from = 0; !pieces.isAtEnd(); from = pieces.getTotalBytesRead()) {
                    var alone = rng.nextBoolean();
                    var count = alone ? 1 : rng.nextInt(4);
                    while (count-- > 0 && !pieces.isAtEnd()) {
                        pieces.skipField(wireType);
                    }
                    var piece = Arrays.copyOfRange(numbers, from, pieces.getTotalBytesRead());
                    if (alone) {
                        out.write(descriptor.getNumber() << 3 | wireType);
                        out.write(piece);
                    } else {
                        out.write(field(descriptor.getNumber(), piece));
                    }
                }
            } else {
                out.write(field);
            }
        }
        return out.toByteArray();
    }

    /// The encoded fields of a message, each with its tag.
    private static List<byte[]> fields(byte[] message) throws IOException {
        var fields = new ArrayList<byte[]>();
        var in = CodedInputStream.newInstance(message);
        for (var from = 0; !in.isAtEnd(); from = in.getTotalBytesRead()) {
            in.skipField(in.readTag());
            fields.add(Arrays.copyOfRange(message, from, in.getTotalBytesRead()));
        }
        return fields;
    }

    static byte[] field(int number, byte[] content) {
        var result = new byte[CodedOutputStream.computeByteArraySize(number, content)];
        try {
            CodedOutputStream.newInstance(result).writeByteArray(number, content);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        return result;
    }

    static byte[] join(byte[]... parts) {
        var out = new ByteArrayOutputStream();
        for (var part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }
}
