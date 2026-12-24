package dev.nthings.otlp4j.core.result;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.signal.UndecodablePayloadException;
import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class DeliveryResultTest {

    @Test
    @DisplayName("a permanent rejection cannot carry a retryAfter hint")
    void permanentRejectionHasNoRetryAfter() {
        assertThatThrownBy(() -> new Rejected(
                        Disposition.PERMANENT, DeliveryReason.LOCAL_FAILURE, "x", null, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryable");
    }

    @Test
    @DisplayName("permanentFrom unwraps a CompletionException and normalizes the message")
    void permanentFromUnwraps() {
        var root = new IllegalStateException("root");
        var wrapped = new CompletionException(root);
        var result = DeliveryResult.permanentFrom("export", wrapped);
        assertThat(result.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(result.reason()).isEqualTo(DeliveryReason.LOCAL_FAILURE);
        assertThat(result.cause()).isSameAs(root);
        assertThat(result.message()).isEqualTo("export: " + root);

        var direct = DeliveryResult.permanentFrom("export", root);
        assertThat(direct.cause()).isSameAs(root);
    }

    @Test
    @DisplayName("permanentFrom rethrows an Error and restores the interrupt flag")
    void permanentFromErrorAndInterrupt() {
        var error = new StackOverflowError();
        assertThatThrownBy(() -> DeliveryResult.permanentFrom("x", error))
                .isSameAs(error);

        try {
            var result = DeliveryResult.permanentFrom("x", new InterruptedException("stop"));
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
        var result = DeliveryResult.fromFailure("export", new CompletionException(root));
        assertThat(result.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(result.reason()).isEqualTo(DeliveryReason.LOCAL_FAILURE);
        assertThat(result.cause()).isSameAs(root);
        assertThat(result.message()).isEqualTo("export: " + root);
        assertThat(result.retryAfter()).isNull();
    }

    @Test
    @DisplayName("fromFailure keeps an undecodable payload permanent and a timeout retryable")
    void fromFailureClassifiesKnownCauses() {
        var undecodable = DeliveryResult.fromFailure(
                "x", new UndecodablePayloadException("bad", new IllegalStateException()));
        assertThat(undecodable.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(undecodable.reason()).isEqualTo(DeliveryReason.PROTOCOL_TRANSLATION);

        var timeout = DeliveryResult.fromFailure(
                "x", new CompletionException(new TimeoutException("slow")));
        assertThat(timeout.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(timeout.reason()).isEqualTo(DeliveryReason.TIMEOUT);
    }

    @Test
    @DisplayName("fromFailure rethrows an Error and restores the interrupt flag")
    void fromFailureErrorAndInterrupt() {
        var error = new StackOverflowError();
        assertThatThrownBy(() -> DeliveryResult.fromFailure("x", error)).isSameAs(error);

        try {
            var result = DeliveryResult.fromFailure("x", new InterruptedException("stop"));
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(result.disposition()).isEqualTo(Disposition.RETRYABLE);
        } finally {
            // Clear the interrupt so it does not leak into other tests on this thread.
            Thread.interrupted();
        }
    }
}
