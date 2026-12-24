package dev.nthings.otlp4j.transport.internal.client;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.Attributes;
import io.grpc.Metadata;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/// When the channel is told to reconnect. `ExporterReconnectTest` shows that the exporter then does.
class ConnectionWatchTest {

    private final AtomicLong now = new AtomicLong();
    private final AtomicInteger reconnects = new AtomicInteger();
    private final ConnectionWatch watch = new ConnectionWatch(reconnects::incrementAndGet, now::get);

    @Test
    void attemptsThatTimeOutTogetherReconnectOnce() {
        var first = sent();
        var second = sent();
        pass(Duration.ofSeconds(10));
        first.timedOut();
        second.timedOut();

        assertThat(reconnects).hasValue(1);
    }

    @Test
    void aSlowRequestAmongAnsweredOnesKeepsTheConnection() {
        var slow = sent();
        pass(Duration.ofSeconds(9));
        sent().inboundTrailers(new Metadata());
        var next = sent();
        pass(Duration.ofSeconds(1));
        slow.timedOut();

        assertThat(reconnects).hasValue(0);

        pass(Duration.ofSeconds(9));
        next.timedOut();

        assertThat(reconnects).hasValue(1);
    }

    @Test
    void anAttemptLeftOnTheOldConnectionDoesNotBlameTheNewOne() {
        var first = sent();
        pass(Duration.ofSeconds(5));
        var left = sent();
        pass(Duration.ofSeconds(5));
        first.timedOut();
        sent();
        pass(Duration.ofSeconds(5));
        left.timedOut();

        assertThat(reconnects).hasValue(1);
    }

    @Test
    void deadlinesTooShortForTheEndpointReconnectAtMostOnceInAWhile() {
        for (var i = 0; i < 30; i++) {
            var attempt = sent();
            pass(Duration.ofMillis(100));
            attempt.timedOut();
        }

        assertThat(reconnects).hasValue(3);
    }

    @Test
    void aConnectionThatIsStillBeingOpenedGetsMoreTime() {
        for (var i = 0; i < 11; i++) {
            var attempt = watch.attempt();
            pass(Duration.ofSeconds(10));
            attempt.timedOut();
        }

        assertThat(reconnects).hasValue(0);

        var attempt = watch.attempt();
        pass(Duration.ofSeconds(10));
        attempt.timedOut();

        assertThat(reconnects).hasValue(1);
    }

    private ConnectionWatch.Attempt sent() {
        var attempt = watch.attempt();
        attempt.streamCreated(Attributes.EMPTY, new Metadata());
        return attempt;
    }

    private void pass(Duration time) {
        now.addAndGet(time.toNanos());
    }
}
