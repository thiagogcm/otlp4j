package dev.nthings.otlp4j.core.consumer;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.TracesData;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(10)
class UninterruptedConsumerTest {

    private static final DeliveryResult ACCEPTED = DeliveryResult.accepted(
            new Provenance(ComponentId.parse("file"), ComponentKind.EXPORTER, TRACES));

    private final Payload<TracesData> payload = Payload.of(TRACES, new TracesData(List.of()));

    @Test
    void aCallerThatIsInterruptedLeavesTheSharedChannelOpen(@TempDir Path directory) throws Exception {
        var entered = new CountDownLatch(1);
        var callerHasLeft = new CountDownLatch(1);
        var written = new CountDownLatch(1);
        try (var channel = FileChannel.open(
                directory.resolve("shared"), StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            var consumer = SignalConsumer.<TracesData>uninterrupted((context, data) -> {
                entered.countDown();
                callerHasLeft.await();
                try {
                    channel.write(ByteBuffer.wrap(new byte[] {1}));
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
                written.countDown();
                return ACCEPTED;
            });
            var request = new FutureTask<>(() -> consumer.consume(ConsumeContext.defaults(), payload));
            var thread = Thread.ofVirtual().start(request);
            entered.await();

            thread.interrupt();

            assertThatThrownBy(request::get).hasCauseInstanceOf(InterruptedException.class);
            callerHasLeft.countDown();
            assertThat(written.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(channel.isOpen()).isTrue();
        }
    }

    @Test
    void theDelegatesResultAndExceptionReachTheCaller() throws InterruptedException {
        var failure = new IllegalStateException("disk full");

        assertThat(SignalConsumer.<TracesData>uninterrupted((_, _) -> ACCEPTED)
                .consume(ConsumeContext.defaults(), payload)).isEqualTo(ACCEPTED);
        assertThatThrownBy(() -> SignalConsumer.<TracesData>uninterrupted((_, _) -> {
            throw failure;
        }).consume(ConsumeContext.defaults(), payload)).isSameAs(failure);
    }
}
