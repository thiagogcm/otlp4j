package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.delivery.storage.MemoryStorage;
import dev.nthings.otlp4j.core.delivery.storage.PayloadSizer;
import dev.nthings.otlp4j.core.delivery.storage.QueueId;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.FlushReport;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.core.telemetry.GatewayMetrics;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongSupplier;
import org.jspecify.annotations.Nullable;

/// Fixtures for the delivery queue tests: a payload of a given item count, a consume context, and a
/// programmable downstream that records what it receives and can be gated on a latch.
final class DeliverySupport {

    static final ConsumeContext CTX = ConsumeContext.of(
            ClientMetadata.empty(), Deadline.after(Duration.ofSeconds(30), Clock.systemUTC()));
    static final ConsumeContext ANYONE = ConsumeContext.defaults();
    static final Duration FIVE_SECONDS = Duration.ofSeconds(5);

    /// The queue the tests observe.
    static final QueueId QUEUE = new QueueId(ComponentId.parse("test"), Signal.TRACES);

    /// Weighs a payload at one byte per span, so a test reads capacities and batch sizes in spans.
    static final PayloadSizer<TracesData> SPANS = Payload::itemCount;

    /// As [#SPANS], for a queue that keeps its payloads in memory and so never encodes one.
    static final PayloadCodec<TracesData> SPAN_COUNTS = new PayloadCodec<>() {
        @Override
        public long sizeOf(Payload<TracesData> payload) {
            return payload.itemCount();
        }

        @Override
        public ByteBuffer encode(Payload<TracesData> payload) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Payload<TracesData> decode(ByteBuffer bytes, long itemCount) {
            throw new UnsupportedOperationException();
        }
    };

    private DeliverySupport() {}

    /// A queue without batching or redelivery.
    static DeliveryQueue<TracesData> queue(
            QueuePolicy policy, SignalConsumer<TracesData> next, Measured measured) {
        return new DeliveryQueue<>(policy, EntryLimits.NONE, SPANS, new MemoryStorage<>(), next, QUEUE, measured.metrics());
    }

    /// What the instruments of one queue report.
    static final class Measured implements GatewayMetrics {

        private final Map<String, AtomicLong> counters = new ConcurrentHashMap<>();
        private final List<Long> waits = new CopyOnWriteArrayList<>();
        private volatile @Nullable LongSupplier heldBytes;

        QueueMetrics metrics() {
            return new QueueMetrics(this, QUEUE);
        }

        long lost() {
            return counters.get("otlp4j.exporter.queue.lost.items").get();
        }

        long refused() {
            return counters.get("otlp4j.exporter.queue.refused.items").get();
        }

        /// How long the oldest payload of each batch waited, in nanoseconds.
        List<Long> waits() {
            return waits;
        }

        /// The size gauge, or null while none is registered.
        @Nullable LongSupplier heldBytes() {
            return heldBytes;
        }

        @Override
        public LongCounter counter(String name, String unit, String description, Map<String, String> attributes) {
            return counters.computeIfAbsent(name, _ -> new AtomicLong())::addAndGet;
        }

        @Override
        public DurationHistogram durationHistogram(String name, String description, Map<String, String> attributes) {
            return waits::add;
        }

        @Override
        public Registration gauge(
                String name, String unit, String description, Map<String, String> attributes, LongSupplier value) {
            heldBytes = value;
            return () -> heldBytes = null;
        }
    }

    /// The report of a flush that must drain within five seconds.
    static FlushReport flushed(DeliveryQueue<?> queue) {
        return inTime(() -> queue.flush(TimeBudget.of(FIVE_SECONDS)));
    }

    static FlushReport stopped(DeliveryQueue<?> queue) {
        return inTime(() -> queue.drainAndStop(TimeBudget.of(FIVE_SECONDS)));
    }

    private static FlushReport inTime(Callable<FlushReport> operation) {
        try {
            return operation.call();
        } catch (Exception failure) {
            throw new AssertionError("the queue did not drain", failure);
        }
    }

    static Payload<TracesData> traces(int spanCount) {
        var spans = new ArrayList<Span>();
        for (var i = 0; i < spanCount; i++) {
            spans.add(Span.builder().name("span-" + i).build());
        }
        return Payload.of(TracesData.of(Resource.EMPTY, InstrumentationScope.of("lib"), spans));
    }

    /// A downstream that records each attempt, optionally blocks on a latch, and answers with a
    /// programmable result that may depend on the attempt number.
    static final class Recording implements SignalConsumer<TracesData> {

        private final List<Payload<TracesData>> received = new CopyOnWriteArrayList<>();
        private final List<Long> attemptTimes = new CopyOnWriteArrayList<>();
        private final AtomicInteger completions = new AtomicInteger();
        private volatile @Nullable CountDownLatch gate;
        private volatile Function<Integer, DeliveryResult> answer = attempt -> DeliveryResult.accepted();

        /// Answers every attempt with `result`.
        void always(DeliveryResult result) {
            this.answer = attempt -> result;
        }

        /// Answers attempt `n` (starting at 1) with `answer.apply(n)`.
        void byAttempt(Function<Integer, DeliveryResult> answer) {
            this.answer = answer;
        }

        void gate(@Nullable CountDownLatch latch) {
            this.gate = latch;
        }

        List<Payload<TracesData>> received() {
            return List.copyOf(received);
        }

        /// `System.nanoTime()` at the start of each attempt.
        List<Long> attemptTimes() {
            return List.copyOf(attemptTimes);
        }

        long totalItems() {
            return received.stream().mapToLong(Payload::itemCount).sum();
        }

        int completions() {
            return completions.get();
        }

        @Override
        public DeliveryResult consume(ConsumeContext context, Payload<TracesData> data) throws InterruptedException {
            attemptTimes.add(System.nanoTime());
            received.add(data);
            var attempt = received.size();
            var latch = gate;
            if (latch != null) {
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            var result = answer.apply(attempt);
            completions.incrementAndGet();
            return result;
        }
    }
}
