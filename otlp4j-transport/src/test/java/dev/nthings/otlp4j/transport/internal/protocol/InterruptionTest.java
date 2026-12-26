package dev.nthings.otlp4j.transport.internal.protocol;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class InterruptionTest {

    @AfterEach
    void clearTheFlag() {
        Thread.interrupted();
    }

    @Test
    void aRequestTheOperationDidNotNoticeDoesNotReachWhatTheThreadDoesNext() {
        try (var interruption = new Interruption()) {
            interruption.request();
        }

        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    @Test
    void aRequestAfterTheOperationIsIgnored() {
        var interruption = new Interruption();
        interruption.close();

        interruption.request();

        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }
}
