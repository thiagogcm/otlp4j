package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.conformance.FakeBackend.Answer.ACCEPTED;
import static dev.nthings.otlp4j.conformance.FakeBackend.Answer.INVALID;
import static dev.nthings.otlp4j.conformance.FakeBackend.Answer.NONE;
import static dev.nthings.otlp4j.conformance.FakeBackend.Answer.UNAVAILABLE;
import static dev.nthings.otlp4j.conformance.FakeBackend.Answer.unavailableFor;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.conformance.FakeBackend.Answer;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.policy.TimeoutPolicy;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// The retry and timeout policies of an exporter that sends over a real connection.
///
/// The tests that compare times with a limit are tagged `policy-timing`. A pause of the machine can break them,
/// so the build runs them apart and gives them a second try.
@Timeout(60)
class ExporterPolicyTest {

    private static final String TIMING = "policy-timing";

    /// How much later than planned an attempt may arrive.
    private static final Duration LATE = Duration.ofMillis(500);

    /// How much earlier than planned an attempt may seem to arrive.
    private static final Duration EARLY = Duration.ofMillis(30);

    private static final BackoffPolicy NO_WAIT = constant(Duration.ofMillis(1));
    private static final TimeoutPolicy AMPLE = new TimeoutPolicy(Duration.ofSeconds(2), Duration.ofSeconds(20));

    /// One export as the caller and the backend saw it.
    private record Export(DeliveryResult result, Duration elapsed, int attempts, List<Duration> gaps, long retries) {}

    @DisplayName("an export that succeeds at once is not repeated")
    @ParameterizedTest
    @EnumSource
    void firstAttemptSucceeds(OtlpProtocol protocol) throws InterruptedException {
        var export = export(protocol, retry(5, NO_WAIT), AMPLE, ACCEPTED);

        assertThat(export.result()).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(export.attempts()).isEqualTo(1);
        assertThat(export.retries()).isZero();
    }

    @DisplayName("an export is repeated until it succeeds")
    @ParameterizedTest
    @EnumSource
    void thirdAttemptSucceeds(OtlpProtocol protocol) throws InterruptedException {
        var export = export(protocol, retry(5, NO_WAIT), AMPLE, UNAVAILABLE, UNAVAILABLE, ACCEPTED);

        assertThat(export.result()).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(export.attempts()).isEqualTo(3);
        assertThat(export.retries()).isEqualTo(2);
    }

    @DisplayName("maxAttempts counts the first attempt too")
    @ParameterizedTest
    @EnumSource
    void attemptsRunOut(OtlpProtocol protocol) throws InterruptedException {
        var export = export(protocol, retry(5, NO_WAIT), AMPLE, UNAVAILABLE);

        assertThat(reason(export)).isEqualTo(DeliveryReason.DOWNSTREAM);
        assertThat(export.attempts()).isEqualTo(5);
        assertThat(export.retries()).isEqualTo(4);
    }

    @DisplayName("a permanent rejection is not repeated")
    @ParameterizedTest
    @EnumSource
    void permanentRejectionEndsTheExport(OtlpProtocol protocol) throws InterruptedException {
        var export = export(protocol, retry(5, NO_WAIT), AMPLE, INVALID);

        assertThat(reason(export)).isEqualTo(DeliveryReason.DOWNSTREAM);
        assertThat(export.attempts()).isEqualTo(1);
    }

    @Tag(TIMING)
    @DisplayName("the wait between attempts grows up to its limit")
    @ParameterizedTest
    @EnumSource
    void backoffGrowsToItsLimit(OtlpProtocol protocol) throws InterruptedException {
        // Without the limit the last wait would be 2.5 seconds.
        var backoff = new BackoffPolicy(Duration.ofMillis(20), 5.0, 0.0, Duration.ofMillis(120));
        var export = export(protocol, retry(5, backoff), AMPLE, UNAVAILABLE);

        assertThat(export.gaps()).hasSize(4)
                .allSatisfy(gap -> assertThat(gap).isLessThanOrEqualTo(Duration.ofMillis(120).plus(LATE)));
        assertThat(export.gaps().getFirst()).isGreaterThanOrEqualTo(Duration.ofMillis(20).minus(EARLY));
        assertThat(export.gaps().getLast()).isGreaterThanOrEqualTo(Duration.ofMillis(120).minus(EARLY));
    }

    @Tag(TIMING)
    @DisplayName("the wait that the server asks for replaces the backoff")
    @ParameterizedTest
    @EnumSource
    void serverWaitIsHonoured(OtlpProtocol protocol) throws InterruptedException {
        var export = export(protocol, retry(5, NO_WAIT), AMPLE, unavailableFor(1), ACCEPTED);

        assertThat(export.gaps()).singleElement()
                .satisfies(gap -> assertThat(gap).isGreaterThanOrEqualTo(Duration.ofSeconds(1).minus(EARLY)));
    }

    @Tag(TIMING)
    @DisplayName("a policy can ignore the wait that the server asks for")
    @ParameterizedTest
    @EnumSource
    void serverWaitIsIgnored(OtlpProtocol protocol) throws InterruptedException {
        var export = export(protocol, new RetryPolicy(5, NO_WAIT, false), AMPLE, unavailableFor(2), ACCEPTED);

        assertThat(export.result()).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(export.gaps()).singleElement()
                .satisfies(gap -> assertThat(gap).isLessThan(Duration.ofSeconds(1)));
    }

    @Tag(TIMING)
    @DisplayName("an attempt without an answer is given up and repeated")
    @ParameterizedTest
    @EnumSource
    void attemptTimeoutIsRetried(OtlpProtocol protocol) throws InterruptedException {
        var timeout = new TimeoutPolicy(Duration.ofMillis(200), Duration.ofSeconds(5));
        var export = export(protocol, retry(5, NO_WAIT), timeout, NONE, ACCEPTED);

        assertThat(export.result()).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(export.attempts()).isEqualTo(2);
        assertThat(export.elapsed()).isLessThan(Duration.ofSeconds(3));
    }

    @Tag(TIMING)
    @DisplayName("the total timeout ends the export and its retries")
    @ParameterizedTest
    @EnumSource
    void totalTimeoutEndsTheExport(OtlpProtocol protocol) throws InterruptedException {
        var total = Duration.ofMillis(600);
        var export = export(protocol, retry(100, NO_WAIT), new TimeoutPolicy(Duration.ofMillis(150), total), NONE);

        assertThat(reason(export)).isEqualTo(DeliveryReason.TIMEOUT);
        assertThat(export.elapsed()).isBetween(total.minus(EARLY), total.plus(LATE));
        assertThat(export.attempts()).isBetween(1, 4);
    }

    @Tag(TIMING)
    @DisplayName("a total timeout as long as that of one attempt leaves no time for a retry")
    @ParameterizedTest
    @EnumSource
    void oneTimeoutForBoth(OtlpProtocol protocol) throws InterruptedException {
        // Long enough for the first connection.
        var timeout = Duration.ofSeconds(1);
        var export = export(protocol, retry(3, constant(Duration.ofMillis(50))), new TimeoutPolicy(timeout, timeout), NONE);

        assertThat(reason(export)).isEqualTo(DeliveryReason.TIMEOUT);
        assertThat(export.elapsed()).isLessThanOrEqualTo(timeout.plus(LATE));
        assertThat(export.attempts()).isEqualTo(1);
    }

    private static Export export(
            OtlpProtocol protocol, RetryPolicy retry, TimeoutPolicy timeout, Answer... script) throws InterruptedException {
        var metrics = new RecordingGatewayMetrics();
        try (var backend = FakeBackend.start(protocol, script)) {
            var config = backend.destination().retryPolicy(retry).timeoutPolicy(timeout).build();
            DeliveryResult result;
            Duration elapsed;
            try (var exporter = OtlpExporter.builder().config(config).metrics(metrics).build().start()) {
                var batch = Fixtures.traceData(Fixtures.span("probe", Span.Kind.SERVER));
                var start = System.nanoTime();
                result = exporter.export(SignalDescriptor.TRACES, batch);
                elapsed = Duration.ofNanos(System.nanoTime() - start);
            }
            // The exporter is closed, so no further attempt can arrive.
            return new Export(result, elapsed, backend.attempts(), backend.gaps(),
                    metrics.counterValue("otlp4j.exporter.export.retries"));
        }
    }

    private static DeliveryReason reason(Export export) {
        assertThat(export.result()).isInstanceOf(DeliveryResult.Rejected.class);
        return ((DeliveryResult.Rejected) export.result()).reason();
    }

    private static RetryPolicy retry(int maxAttempts, BackoffPolicy backoff) {
        return new RetryPolicy(maxAttempts, backoff, true);
    }

    private static BackoffPolicy constant(Duration wait) {
        return new BackoffPolicy(wait, 1.0, 0.0, wait);
    }
}
