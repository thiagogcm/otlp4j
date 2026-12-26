package dev.nthings.otlp4j.transport.internal.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import java.io.ByteArrayInputStream;
import java.util.Random;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("AdmissionControl")
class AdmissionControlTest {

    private static AdmissionControl admission(int maxRequests, long maxBytes) {
        var settings = ReceiverSettings.defaults(OtlpProtocol.GRPC).with(draft -> {
            draft.maxInFlightRequests = maxRequests;
            draft.maxInFlightBytes = maxBytes;
        });
        return new AdmissionControl(settings, GatewayMetrics.noop(), ComponentId.parse("otlp"));
    }

    private static void assertRefused(ThrowingCallable request) {
        assertThatExceptionOfType(AtCapacityException.class).isThrownBy(request);
    }

    @DisplayName("request cap admits up to the limit, refuses beyond, and recovers on release")
    @Test
    void requestCapAdmitsAndRecovers() throws Exception {
        var admission = admission(2, 0);
        var first = admission.admit();
        var second = admission.admit();

        assertRefused(admission::admit);

        first.close();
        first.close();
        assertThat(admission.inFlightRequests()).isEqualTo(1);
        var third = admission.admit();
        assertRefused(admission::admit);
        second.close();
        third.close();
        assertThat(admission.inFlightRequests()).isZero();
    }

    @DisplayName("a request that finds no room for its body gives back its place and what it had reserved")
    @Test
    void byteCapRefusesOvershoot() throws Exception {
        var admission = admission(0, 100);
        var held = admission.admit();
        held.reserve(60);
        var growing = admission.admit();
        growing.reserve(40);

        assertRefused(() -> growing.reserve(41));

        assertThat(admission.inFlightRequests()).isEqualTo(1);
        assertThat(admission.inFlightBytes()).isEqualTo(60);
        growing.close();
        held.close();
        assertThat(admission.inFlightRequests()).isZero();
        assertThat(admission.inFlightBytes()).isZero();
    }

    @DisplayName("of two requests that outgrow the byte cap together, one gets through")
    @Test
    void competingRequestsMakeProgress() throws Exception {
        var admission = admission(0, 100);
        var first = admission.admit();
        var second = admission.admit();
        first.reserve(50);
        second.reserve(50);

        assertRefused(() -> first.reserve(100));
        second.reserve(10_000);

        assertThat(admission.inFlightBytes()).isEqualTo(10_000);
        assertRefused(admission::admit);
        second.close();
        admission.admit().close();
    }

    @DisplayName("reading a body reserves no room beyond what its arrival did, unless it grows")
    @Test
    void readingCountsTheArrivedBytesOnce() throws Exception {
        var admission = admission(0, 100);
        var permit = admission.admit();
        permit.reserve(30);

        assertThat(BodyReader.read(new ByteArrayInputStream(new byte[30]), permit, 30, 1000)).hasSize(30);
        assertThat(admission.inFlightBytes()).isEqualTo(30);
        assertThat(BodyReader.read(new ByteArrayInputStream(new byte[70]), permit, 0, 1000)).hasSize(70);
        assertThat(admission.inFlightBytes()).isEqualTo(70);
        permit.close();
        permit.reserve(80);
        assertThat(admission.inFlightBytes()).isZero();
    }

    @DisplayName("a body is read no further than there is room for it")
    @Test
    void readingStopsAtTheCap() throws Exception {
        var admission = admission(0, 100_000);
        var held = admission.admit();
        held.reserve(50_000);
        var body = new ByteArrayInputStream(new byte[10_000_000]);

        assertRefused(() -> BodyReader.read(body, admission.admit(), 0, 20_000_000));

        assertThat(body.available()).isGreaterThan(9_900_000);
        assertThat(admission.inFlightBytes()).isEqualTo(50_000);
        assertRefused(() -> BodyReader.read(body, admission.admit(), 60_000, 20_000_000));
        assertThat(admission.inFlightBytes()).isEqualTo(50_000);
    }

    @DisplayName("a body of any size is read whole, whatever size was expected, up to the largest allowed")
    @Test
    void readsWholeBodies() throws Exception {
        for (var size : new int[] {0, 1, 100, 16 * 1024, 300_000}) {
            var body = new byte[size];
            new Random(size).nextBytes(body);
            for (var expected : new long[] {0, 1, size, size + 5}) {
                try (var permit = admission(0, 0).admit()) {
                    assertThat(BodyReader.read(new ByteArrayInputStream(body), permit, expected, 300_000))
                            .isEqualTo(body);
                }
            }
        }
        var permit = admission(0, 0).admit();
        assertThatExceptionOfType(BodyReader.TooLargeException.class)
                .isThrownBy(() -> BodyReader.read(new ByteArrayInputStream(new byte[101]), permit, 101, 100));
    }

    @DisplayName("a large body that is arriving reserves some room ahead, but none that another request could need")
    @Test
    void arrivingBodiesReserveAhead() throws Exception {
        var step = 64 * 1024;
        var admission = admission(0, 4 * step);
        var large = admission.admit();
        large.reserveAhead(1000, 10 * step);
        assertThat(admission.inFlightBytes()).isEqualTo(1000);
        large.reserveAhead(step + 1, 10 * step);
        assertThat(admission.inFlightBytes()).isEqualTo(2 * step);
        large.reserveAhead(2 * step + 1, 2 * step + 100);
        assertThat(admission.inFlightBytes()).isEqualTo(2 * step + 100);

        var other = admission.admit();
        other.reserveAhead(step + 1, Long.MAX_VALUE);
        assertThat(admission.inFlightBytes()).isEqualTo(3 * step + 101);
        assertRefused(() -> other.reserveAhead(2 * step, Long.MAX_VALUE));
        assertThat(admission.inFlightBytes()).isEqualTo(2 * step + 100);
        large.close();
        assertThat(admission.inFlightBytes()).isZero();
    }
}
