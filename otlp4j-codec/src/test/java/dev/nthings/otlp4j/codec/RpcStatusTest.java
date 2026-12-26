package dev.nthings.otlp4j.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import com.google.rpc.RequestInfo;
import com.google.rpc.RetryInfo;
import com.google.rpc.Status;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Random;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/// Compares with the classes that the protobuf library generates for the same messages.
@DisplayName("RpcStatus")
class RpcStatusTest {

    private static com.google.protobuf.Duration duration(long seconds, int nanos) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(seconds).setNanos(nanos).build();
    }

    private static Any retryInfo(long seconds, int nanos) {
        return Any.pack(RetryInfo.newBuilder().setRetryDelay(duration(seconds, nanos)).build());
    }

    @DisplayName("a status with a wait is written as the protobuf library does")
    @ParameterizedTest
    @CsvSource({"14, 1, 750000000", "14, 0, 1", "8, 300, 0", "0, 0, 0", "-1, 9223372036854775807, 999999999"})
    void encodesRetryInfo(int code, long seconds, int nanos) throws InvalidMessageException {
        var status = new RpcStatus(code, "später", Duration.ofSeconds(seconds, nanos));
        var expected = Status.newBuilder()
                .setCode(code)
                .setMessage("später")
                .addDetails(retryInfo(seconds, nanos))
                .build();

        assertThat(status.encode()).isEqualTo(expected.toByteArray());
        assertThat(RpcStatus.decode(expected.toByteArray())).isEqualTo(status);
    }

    @DisplayName("a status without a wait is written as the protobuf library does, in both encodings")
    @ParameterizedTest
    @CsvSource({"3, 'unexpected \"field\"'", "0, ''", "13, 'line\nbreak'"})
    void encodesStatus(int code, String message) throws InvalidProtocolBufferException, InvalidMessageException {
        var status = new RpcStatus(code, message);
        var expected = Status.newBuilder().setCode(code).setMessage(message).build();
        var json = Status.newBuilder();
        JsonFormat.parser().merge(
                new String(status.encode(WireEncoding.JSON), StandardCharsets.UTF_8), json);

        assertThat(status.encode()).isEqualTo(expected.toByteArray());
        assertThat(status.encode(WireEncoding.PROTOBUF)).isEqualTo(expected.toByteArray());
        assertThat(json.build()).isEqualTo(expected);
        assertThat(RpcStatus.decode(expected.toByteArray())).isEqualTo(status);
    }

    @DisplayName("the first RetryInfo counts, whatever other details there are")
    @Test
    void firstRetryInfo() throws InvalidMessageException {
        var status = Status.newBuilder()
                .addDetails(Any.pack(RequestInfo.newBuilder().setRequestId("7").build()))
                .addDetails(Any.newBuilder().setTypeUrl("google.rpc.RetryInfo").setValue(retryInfo(1, 0).getValue()))
                .addDetails(retryInfo(2, 0).toBuilder().setTypeUrl("example.com/types/google.rpc.RetryInfo"))
                .addDetails(retryInfo(3, 0))
                .build();

        assertThat(RpcStatus.decode(status.toByteArray()).retryDelay()).isEqualTo(Duration.ofSeconds(2));
    }

    @DisplayName("a RetryInfo that cannot be read asks for no wait, and leaves the rest readable")
    @Test
    void unreadableRetryInfo() throws InvalidMessageException {
        var cutOff = Any.newBuilder()
                .setTypeUrl("type.googleapis.com/google.rpc.RetryInfo")
                .setValue(ByteString.copyFrom(new byte[] {0x0a, 0x7f, 0x01}));

        for (var details : new Any[] {cutOff.build(), retryInfo(Long.MAX_VALUE, Integer.MAX_VALUE)}) {
            var status = Status.newBuilder().setCode(14).setMessage("busy").addDetails(details).build();
            assertThat(RpcStatus.decode(status.toByteArray())).isEqualTo(new RpcStatus(14, "busy"));
        }
    }

    @DisplayName("what the protobuf library reads or refuses is read or refused in the same way")
    @Test
    void mutated() throws Exception {
        var rng = new Random(42);
        for (var i = 0; i < 20_000; i++) {
            var valid = Status.newBuilder().setCode(rng.nextInt()).setMessage("retry in a while");
            if (rng.nextBoolean()) {
                valid.addDetails(Any.pack(RequestInfo.newBuilder().setRequestId("7").build()));
            }
            valid.addDetails(retryInfo(rng.nextInt(100), rng.nextInt(1_000_000_000)));
            var bytes = WireMessages.mutate(valid.build().toByteArray(), rng);

            Status expected;
            try {
                expected = Status.parseFrom(bytes);
            } catch (InvalidProtocolBufferException e) {
                assertThatThrownBy(() -> RpcStatus.decode(bytes)).isInstanceOf(InvalidMessageException.class);
                continue;
            }
            assertThat(RpcStatus.decode(bytes)).isEqualTo(
                    new RpcStatus(expected.getCode(), expected.getMessage(), retryDelay(expected)));
        }
    }

    private static @Nullable Duration retryDelay(Status status) {
        for (var detail : status.getDetailsList()) {
            if (detail.is(RetryInfo.class)) {
                try {
                    var delay = detail.unpack(RetryInfo.class).getRetryDelay();
                    return Duration.ofSeconds(delay.getSeconds(), delay.getNanos());
                } catch (InvalidProtocolBufferException | ArithmeticException e) {
                    return null;
                }
            }
        }
        return null;
    }
}
