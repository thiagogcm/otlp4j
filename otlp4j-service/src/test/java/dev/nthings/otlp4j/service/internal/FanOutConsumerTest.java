package dev.nthings.otlp4j.service.internal;

import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.DeliveryResult.Accepted;
import dev.nthings.otlp4j.core.result.DeliveryResult.Partial;
import dev.nthings.otlp4j.core.result.DeliveryResult.Rejected;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// The merged result of a fan-out tells the sender the worst any peer did with its payload.
class FanOutConsumerTest {

    private static final Provenance TRACES_EXPORTER =
            new Provenance(new ComponentId("otlp", ""), ComponentKind.EXPORTER, SignalDescriptor.TRACES);

    private static final Provenance METRICS_EXPORTER =
            new Provenance(new ComponentId("otlp", "2"), ComponentKind.EXPORTER, SignalDescriptor.METRICS);

    @Test
    @DisplayName("a merge of all-accepted peers is accepted, preserving the first peer's provenance")
    void allAccepted() {
        var merged = FanOutConsumer.merge(List.of(
                DeliveryResult.accepted(TRACES_EXPORTER), DeliveryResult.accepted(METRICS_EXPORTER)));
        assertThat(merged).isInstanceOf(Accepted.class);
        assertThat(merged.provenance()).isEqualTo(TRACES_EXPORTER);
    }

    @Test
    @DisplayName("a merge reports the worst-case partial count and concatenates messages")
    void partials() {
        var merged = (Partial) FanOutConsumer.merge(List.of(
                DeliveryResult.accepted(TRACES_EXPORTER),
                DeliveryResult.partial(2, "a", TRACES_EXPORTER),
                DeliveryResult.partial(5, "b", METRICS_EXPORTER)));
        assertThat(merged.rejectedItems()).isEqualTo(5);
        assertThat(merged.message()).isEqualTo("a; b");
        assertThat(merged.provenance()).isEqualTo(TRACES_EXPORTER);
    }

    @Test
    @DisplayName("a retryable merge carries the longest retryAfter")
    void retryable() {
        var shortHint = DeliveryResult.throttled(Duration.ofSeconds(1), "one", TRACES_EXPORTER);
        var longHint = DeliveryResult.throttled(Duration.ofSeconds(3), "two", METRICS_EXPORTER);
        var merged = (Rejected) FanOutConsumer.merge(List.of(shortHint, longHint));
        assertThat(merged.disposition()).isEqualTo(Disposition.RETRYABLE);
        assertThat(merged.retryAfter()).isEqualTo(Duration.ofSeconds(3));
        assertThat(merged.provenance()).isEqualTo(TRACES_EXPORTER);
        assertThat(merged.message()).isEqualTo("one; two");
    }

    @Test
    @DisplayName("a permanent peer makes the merge permanent, drops the hint, and is attributed to that peer")
    void permanentDominates() {
        var cause = new RuntimeException("perm cause");
        var retryable = DeliveryResult.throttled(Duration.ofSeconds(5), "retry", TRACES_EXPORTER);
        var permanent = DeliveryResult.permanent("nope", cause, METRICS_EXPORTER);
        var merged = (Rejected) FanOutConsumer.merge(List.of(retryable, permanent));
        assertThat(merged.disposition()).isEqualTo(Disposition.PERMANENT);
        assertThat(merged.retryAfter()).isNull();
        assertThat(merged.cause()).isSameAs(cause);
        // The permanent peer forced the disposition, so its provenance, reason, and cause are the
        // ones carried, even though a retryable peer came first in the list.
        assertThat(merged.provenance()).isEqualTo(METRICS_EXPORTER);
        assertThat(merged.reason()).isEqualTo(permanent.reason());
    }
}
