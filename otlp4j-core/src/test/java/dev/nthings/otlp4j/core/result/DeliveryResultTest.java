package dev.nthings.otlp4j.core.result;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryResult.Accepted;
import dev.nthings.otlp4j.core.result.DeliveryResult.Partial;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Delivery failures and fan-out merging preserve loss and provenance.
class DeliveryResultTest {

    private static final Provenance TRACES_EXPORTER =
            new Provenance(new ComponentId("otlp", ""), ComponentKind.EXPORTER, SignalDescriptor.TRACES);

    private static final Provenance METRICS_EXPORTER =
            new Provenance(new ComponentId("otlp", "2"), ComponentKind.EXPORTER, SignalDescriptor.METRICS);

    @Test
    @DisplayName("a permanent rejection cannot carry a retryAfter hint")
    void permanentRejectionHasNoRetryAfter() {
        assertThatThrownBy(() -> new Rejected(
                        Disposition.PERMANENT, DeliveryReason.LOCAL_FAILURE, "x", null, Duration.ofSeconds(1),
                        false, TRACES_EXPORTER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryable");
    }

    @Test
    @DisplayName("permanentFrom unwraps a CompletionException and normalizes the message")
    void permanentFromUnwraps() {
        var root = new IllegalStateException("root");
        var wrapped = new CompletionException(root);
        var result = (Rejected) DeliveryResult.permanentFrom("export", wrapped, TRACES_EXPORTER);
        assertThat(result.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(result.reason()).isEqualTo(DeliveryReason.LOCAL_FAILURE);
        assertThat(result.cause()).isSameAs(root);
        assertThat(result.message()).isEqualTo("export: " + root);

        var direct = (Rejected) DeliveryResult.permanentFrom("export", root, TRACES_EXPORTER);
        assertThat(direct.cause()).isSameAs(root);
    }

    @Test
    @DisplayName("permanentFrom rethrows an Error and restores the interrupt flag")
    void permanentFromErrorAndInterrupt() {
        var error = new StackOverflowError();
        assertThatThrownBy(() -> DeliveryResult.permanentFrom("x", error, TRACES_EXPORTER))
                .isSameAs(error);

        try {
            var result = (Rejected) DeliveryResult.permanentFrom("x", new InterruptedException("stop"),
                    TRACES_EXPORTER);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(result.disposition()).isEqualTo(Disposition.PERMANENT);
        } finally {
            // Clear the interrupt so it does not leak into other tests on this thread.
            Thread.interrupted();
        }
    }

    @Test
    @DisplayName("fromFailure defaults an unclassified failure to retryable, unwrapping a CompletionException")
    void fromFailureDefaultsToRetryable() {
        var root = new IllegalStateException("root");
        var result = (Rejected) DeliveryResult.fromFailure("export", new CompletionException(root), TRACES_EXPORTER);
        assertThat(result.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(result.reason()).isEqualTo(DeliveryReason.LOCAL_FAILURE);
        assertThat(result.cause()).isSameAs(root);
        assertThat(result.message()).isEqualTo("export: " + root);
        assertThat(result.retryAfter()).isNull();
        assertThat(result.downstream()).isFalse();
        assertThat(result.provenance()).isEqualTo(TRACES_EXPORTER);
    }

    @Test
    @DisplayName("fromFailure keeps an undecodable payload permanent and a timeout retryable")
    void fromFailureClassifiesKnownCauses() {
        var undecodable = (Rejected) DeliveryResult.fromFailure(
                "x", new UndecodablePayloadException("bad", new IllegalStateException()), TRACES_EXPORTER);
        assertThat(undecodable.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(undecodable.reason()).isEqualTo(DeliveryReason.PROTOCOL_TRANSLATION);

        var timeout = (Rejected) DeliveryResult.fromFailure(
                "x", new CompletionException(new TimeoutException("slow")), TRACES_EXPORTER);
        assertThat(timeout.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(timeout.reason()).isEqualTo(DeliveryReason.TIMEOUT);
    }

    @Test
    @DisplayName("fromFailure rethrows an Error and restores the interrupt flag")
    void fromFailureErrorAndInterrupt() {
        var error = new StackOverflowError();
        assertThatThrownBy(() -> DeliveryResult.fromFailure("x", error, TRACES_EXPORTER)).isSameAs(error);

        try {
            var result = (Rejected) DeliveryResult.fromFailure("x", new InterruptedException("stop"),
                    TRACES_EXPORTER);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(result.disposition()).isEqualTo(Disposition.RETRYABLE);
        } finally {
            // Clear the interrupt so it does not leak into other tests on this thread.
            Thread.interrupted();
        }
    }

    @Test
    @DisplayName("fanOutMerge of all-accepted peers is accepted, preserving the first peer's provenance")
    void fanOutMergeAllAccepted() {
        var merged = DeliveryResult.fanOutMerge(List.of(
                DeliveryResult.accepted(TRACES_EXPORTER), DeliveryResult.accepted(METRICS_EXPORTER)));
        assertThat(merged).isInstanceOf(Accepted.class);
        assertThat(merged.provenance()).isEqualTo(TRACES_EXPORTER);
    }

    @Test
    @DisplayName("fanOutMerge reports the worst-case partial count and concatenates messages")
    void fanOutMergePartials() {
        var merged = (Partial) DeliveryResult.fanOutMerge(List.of(
                DeliveryResult.accepted(TRACES_EXPORTER),
                DeliveryResult.partial(2, "a", TRACES_EXPORTER),
                DeliveryResult.partial(5, "b", METRICS_EXPORTER)));
        assertThat(merged.rejectedItems()).isEqualTo(5);
        assertThat(merged.message()).isEqualTo("a; b");
        assertThat(merged.provenance()).isEqualTo(TRACES_EXPORTER);
    }

    @Test
    @DisplayName("a retryable fanOut merge carries the longest retryAfter and preserves downstream")
    void fanOutMergeRetryable() {
        var shortHint = DeliveryResult.throttled(Duration.ofSeconds(1), "one", TRACES_EXPORTER);
        var longHint = DeliveryResult.downstream(
                Disposition.RETRYABLE, DeliveryReason.LOCAL_FAILURE, "two", null, Duration.ofSeconds(3),
                METRICS_EXPORTER);
        var merged = (Rejected) DeliveryResult.fanOutMerge(List.of(shortHint, longHint));
        assertThat(merged.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(merged.retryAfter()).isEqualTo(Duration.ofSeconds(3));
        // The first rejecting peer's provenance and downstream flag win.
        assertThat(merged.provenance()).isEqualTo(TRACES_EXPORTER);
        assertThat(merged.downstream()).isFalse();
        assertThat(merged.message()).isEqualTo("one; two");
    }

    @Test
    @DisplayName("a permanent peer makes the merge permanent, drops the hint, and is attributed to that peer")
    void fanOutMergePermanentDominates() {
        var cause = new RuntimeException("perm cause");
        var retryable = DeliveryResult.throttled(Duration.ofSeconds(5), "retry", TRACES_EXPORTER);
        var permanent = (Rejected) DeliveryResult.permanent("nope", cause, METRICS_EXPORTER);
        var merged = (Rejected) DeliveryResult.fanOutMerge(List.of(retryable, permanent));
        assertThat(merged.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(merged.retryAfter()).isNull();
        assertThat(merged.cause()).isSameAs(cause);
        // The permanent peer forced the disposition, so its provenance, reason, and cause are the
        // ones carried, even though a retryable peer came first in the list.
        assertThat(merged.provenance()).isEqualTo(METRICS_EXPORTER);
        assertThat(merged.reason()).isEqualTo(permanent.reason());
        assertThat(merged.downstream()).isEqualTo(permanent.downstream());
    }

    @Test
    @DisplayName("a later permanent downstream peer supplies the merged downstream marker and provenance")
    void fanOutMergePermanentDownstreamNotFirst() {
        // A retryable, non-downstream peer comes first; a permanent, downstream peer comes second.
        var retryable = DeliveryResult.retryable("busy", TRACES_EXPORTER);
        var permanentDownstream = (Rejected) DeliveryResult.downstream(
                Disposition.PERMANENT, DeliveryReason.PROTOCOL_TRANSLATION, "content rejected", null, null,
                METRICS_EXPORTER);
        var merged = (Rejected) DeliveryResult.fanOutMerge(List.of(retryable, permanentDownstream));
        assertThat(merged.disposition()).isEqualTo(Disposition.PERMANENT);
        // The permanent peer forced the outcome, so its downstream marker, reason, and provenance win
        // rather than the earlier retryable peer's.
        assertThat(merged.downstream()).isTrue();
        assertThat(merged.reason()).isEqualTo(DeliveryReason.PROTOCOL_TRANSLATION);
        assertThat(merged.provenance()).isEqualTo(METRICS_EXPORTER);
    }
}
