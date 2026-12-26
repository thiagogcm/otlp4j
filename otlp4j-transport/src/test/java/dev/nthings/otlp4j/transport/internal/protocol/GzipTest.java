package dev.nthings.otlp4j.transport.internal.protocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.codec.WireBytes;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.zip.CRC32;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import java.util.zip.ZipException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/// The gzip of the exporter and the receiver against that of the JDK.
@DisplayName("Gzip")
class GzipTest {

    @DisplayName("the JDK reads what the encoder writes, at every size and level")
    @ParameterizedTest
    @ValueSource(ints = {0, 1, 100, 10_000, 250_000})
    void theJdkReadsTheEncoder(int size) throws IOException {
        for (var level : new int[] {1, 6, 9}) {
            var encoder = new GzipEncoder(level);
            // Twice, for the second to use the state of the first.
            for (var message : new byte[][] {text(size), noise(size)}) {
                var padded = new byte[size + 7];
                System.arraycopy(message, 0, padded, 0, size);

                var encoded = encoder.encode(WireBytes.of(padded, size)).toByteArray();

                assertThat(new GZIPInputStream(new ByteArrayInputStream(encoded)).readAllBytes()).isEqualTo(message);
                assertThat(decode(encoded)).isEqualTo(message);
                assertThat(Arrays.copyOfRange(encoded, 10, encoded.length - 8)).isEqualTo(deflated(message, level));
                assertThat(GzipDecoder.expectedSize(encoded)).isEqualTo(size);
            }
        }
    }

    @DisplayName("the decoder reads what the JDK writes, several members in a row and what follows them included")
    @Test
    void theDecoderReadsTheJdk() throws IOException {
        var first = gzip(text(50_000));
        var second = gzip(noise(70_000));

        assertThat(decode(concat(first, second))).isEqualTo(concat(text(50_000), noise(70_000)));
        assertThat(decode(concat(first, gzip(new byte[0]), second)))
                .isEqualTo(concat(text(50_000), noise(70_000)));
        assertThat(decode(concat(first, new byte[] {1, 2, 3}))).isEqualTo(text(50_000));
        assertThat(decode(concat(first, new byte[] {0x1f}))).isEqualTo(text(50_000));
    }

    @DisplayName("the optional fields of a header are skipped")
    @Test
    void optionalFields() throws IOException {
        var plain = gzip(text(100));
        var header = new byte[] {0x1f, (byte) 0x8b, 8, 2 | 4 | 8 | 16, 0, 0, 0, 0, 0, 0,
                3, 0, 'a', 'b', 'c', 'n', 'a', 'm', 'e', 0, 'n', 'o', 't', 'e', 0, 0, 0};
        var crc = new CRC32();
        crc.update(header, 0, header.length - 2);
        header[header.length - 2] = (byte) crc.getValue();
        header[header.length - 1] = (byte) (crc.getValue() >> 8);

        assertThat(decode(concat(header, Arrays.copyOfRange(plain, 10, plain.length)))).isEqualTo(text(100));
    }

    @DisplayName("data that is cut off, corrupt or no gzip fails")
    @Test
    void whatCannotBeDecoded() throws IOException {
        var intact = gzip(noise(10_000));

        for (var length : IntStream.of(0, 1, 5, 10, 200, intact.length - 9, intact.length - 1).toArray()) {
            assertThatThrownBy(() -> decode(Arrays.copyOf(intact, length))).isInstanceOf(EOFException.class);
        }
        for (var position : new int[] {0, 1, 2, 100, intact.length - 8, intact.length - 1}) {
            var corrupt = intact.clone();
            corrupt[position] ^= 0x55;
            assertThatThrownBy(() -> decode(corrupt)).isInstanceOf(IOException.class);
        }
        assertThatThrownBy(() -> decode(new byte[] {1, 2, 3})).isInstanceOf(ZipException.class);
        // A failure leaves nothing behind for the next one.
        assertThat(decode(intact)).isEqualTo(noise(10_000));
    }

    @DisplayName("a stated size is limited to what is plausible for the message")
    @Test
    void expectedSize() throws IOException {
        var lie = gzip(text(10));
        Arrays.fill(lie, lie.length - 4, lie.length, (byte) 0xff);

        var largerLie = gzip(noise(10_000));
        Arrays.fill(largerLie, largerLie.length - 4, largerLie.length, (byte) 0xff);

        assertThat(GzipDecoder.expectedSize(lie)).isEqualTo(1032L * lie.length);
        assertThat(GzipDecoder.expectedSize(largerLie)).isEqualTo(32L * largerLie.length);
        assertThat(GzipDecoder.expectedSize(new byte[2])).isZero();
    }

    private static byte[] decode(byte[] encoded) throws IOException {
        try (var decoder = new GzipDecoder(new ByteArrayInputStream(encoded))) {
            return decoder.readAllBytes();
        }
    }

    private static byte[] gzip(byte[] message) throws IOException {
        var out = new ByteArrayOutputStream();
        try (var gzip = new GZIPOutputStream(out) {
            {
                def.setLevel(Deflater.BEST_COMPRESSION);
            }
        }) {
            gzip.write(message);
        }
        return out.toByteArray();
    }

    /// What a deflater writes that was never used for another level.
    private static byte[] deflated(byte[] message, int level) {
        try (var deflater = new Deflater(level, true)) {
            deflater.setInput(message);
            deflater.finish();
            var out = new byte[message.length * 2 + 100];
            return Arrays.copyOf(out, deflater.deflate(out));
        }
    }

    private static byte[] text(int size) {
        var text = new byte[size];
        for (var i = 0; i < size; i++) {
            text[i] = (byte) ('a' + i * i % 23);
        }
        return text;
    }

    /// Does not compress, so that it outgrows the space that is usually enough.
    private static byte[] noise(int size) {
        var noise = new byte[size];
        new Random(42).nextBytes(noise);
        return noise;
    }

    private static byte[] concat(byte[]... parts) {
        var out = new ByteArrayOutputStream();
        for (var part : parts) {
            out.writeBytes(part);
        }
        return out.toByteArray();
    }
}
