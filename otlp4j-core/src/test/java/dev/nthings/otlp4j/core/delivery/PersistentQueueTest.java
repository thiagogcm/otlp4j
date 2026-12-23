package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.ANYONE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.FIVE_SECONDS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.PROV;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.SPANS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.flushed;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.stopped;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.delivery.storage.DiskStorage;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/// What a queue on disk still knows after its process has gone, and what it does when the disk fails it.
/// A crash is a copy of the queue's directory taken while the queue runs: that is all a killed process
/// leaves. Capacities are in spans, and a payload's spans carry its name.
@Timeout(60)
class PersistentQueueTest {

    private static final RedeliveryPolicy PATIENT = new RedeliveryPolicy(
            new BackoffPolicy(Duration.ofMillis(5), 1.0, 0.0, Duration.ofMillis(5)), ChronoUnit.FOREVER.getDuration());
    private static final DeliveryResult ACCEPTED = DeliveryResult.accepted(PROV);
    private static final DeliveryResult OUTAGE = DeliveryResult.retryable("outage", PROV);
    /// Large enough that a test writes one segment.
    private static final long ONE_SEGMENT = 1024 * 1024;

    @TempDir
    Path directory;

    private final List<DeliveryQueue<TracesData>> running = new ArrayList<>();
    private final AtomicLong lost = new AtomicLong();
    private final AtomicLong recovered = new AtomicLong();
    private final AtomicLong kept = new AtomicLong();

    @AfterEach
    void stop() {
        running.forEach(DeliverySupport::stopped);
    }

    /// Stores the span names of a payload, one per line.
    private static final PayloadCodec<TracesData> NAMES = new PayloadCodec<>() {
        @Override
        public ByteBuffer encode(Payload<TracesData> payload) {
            return ByteBuffer.wrap(String.join("\n", names(payload)).getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public Payload<TracesData> decode(ByteBuffer bytes, long itemCount) {
            return named(StandardCharsets.UTF_8.decode(bytes).toString().split("\n"));
        }
    };

    private static Payload<TracesData> named(String... names) {
        return Payload.of(SignalDescriptor.TRACES, TracesData.of(Resource.EMPTY, InstrumentationScope.of("lib"),
                Stream.of(names).map(name -> Span.builder().name(name).build()).toList()));
    }

    private static List<String> names(Payload<TracesData> payload) {
        return payload.data().spans().stream().map(Span::name).toList();
    }

    /// A destination that records the names and tenant of every request, and is down until told otherwise.
    private static final class Destination {
        final List<String> accepted = new CopyOnWriteArrayList<>();
        final List<ClientMetadata> metadata = new CopyOnWriteArrayList<>();
        final AtomicLong attempts = new AtomicLong();
        final AtomicBoolean up = new AtomicBoolean();

        static Destination up() {
            var destination = new Destination();
            destination.up.set(true);
            return destination;
        }

        SignalConsumer<TracesData> consumer() {
            return (context, payload) -> {
                attempts.incrementAndGet();
                if (!up.get()) {
                    return CompletableFuture.completedFuture(OUTAGE);
                }
                accepted.addAll(names(payload));
                metadata.add(context.metadata());
                return CompletableFuture.completedFuture(ACCEPTED);
            };
        }
    }

    private DeliveryQueue<TracesData> queue(
            Path directory, DeliveryQueuePolicy policy, long segmentBytes, SignalConsumer<TracesData> next) {
        var queue = new DeliveryQueue<>(policy, PATIENT, SPANS,
                new DiskStorage<>(directory, true, segmentBytes, NAMES), next, PROV, new QueueObserver() {
                    @Override
                    public void lost(long items, String reason) {
                        lost.addAndGet(items);
                    }

                    @Override
                    public void recovered(long items) {
                        recovered.addAndGet(items);
                    }

                    @Override
                    public void kept(long items) {
                        kept.addAndGet(items);
                    }
                });
        running.add(queue);
        queue.start();
        return queue;
    }

    private DeliveryQueue<TracesData> queue(Path directory, Destination destination) {
        return queue(directory, unbatched(1000, OverflowPolicy.FAIL), ONE_SEGMENT, destination.consumer());
    }

    private static DeliveryQueuePolicy unbatched(long capacity, OverflowPolicy overflow) {
        return new DeliveryQueuePolicy(capacity, 1, overflow, null, null);
    }

    private static DeliveryQueuePolicy batchedUpTo(long maxBytes) {
        return new DeliveryQueuePolicy(1000, 1, OverflowPolicy.FAIL,
                new BatchPolicy(maxBytes, maxBytes, Duration.ofHours(1), List.of()), null);
    }

    private static void accept(DeliveryQueue<TracesData> queue, String... names) {
        assertThat(queue.offer(ANYONE, named(names))).isInstanceOf(DeliveryResult.Accepted.class);
    }

    /// What a process killed now would leave.
    private Path crash() throws IOException {
        var copy = Files.createTempDirectory(directory.getParent(), "crash");
        for (var file : files(directory)) {
            Files.copy(file, copy.resolve(file.getFileName()));
        }
        return copy;
    }

    private static List<Path> files(Path directory) throws IOException {
        try (var files = Files.list(directory)) {
            return files.sorted().toList();
        }
    }

    private static List<Path> segments(Path directory) throws IOException {
        return files(directory).stream().filter(file -> file.toString().endsWith(".segment")).toList();
    }

    @Test
    void aCrashDuringAnOutageLosesNothingThatWasAcknowledged() throws Exception {
        var down = new Destination();
        var queue = queue(directory, down);
        accept(queue, "a", "b");
        accept(queue, "c");
        await().until(() -> down.attempts.get() > 0);

        var up = Destination.up();
        var restarted = queue(crash(), up);

        assertThat(flushed(restarted).isSuccess()).isTrue();
        // The first payload was being delivered at the crash; the second was waiting behind it.
        assertThat(up.accepted).containsExactly("a", "b", "c");
        assertThat(recovered).hasValue(3);
    }

    @Test
    void whatWasDeliveredBeforeACrashIsNotDeliveredAgain() throws Exception {
        var destination = Destination.up();
        var queue = queue(directory, destination);
        accept(queue, "delivered");
        flushed(queue);
        destination.up.set(false);
        accept(queue, "waiting");

        var up = Destination.up();
        flushed(queue(crash(), up));

        assertThat(up.accepted).containsExactly("waiting");
    }

    @Test
    void shutdownDuringAnOutageReturnsPromptlyAndLeavesEverythingToTheNextStart() {
        var down = new Destination();
        var queue = queue(directory, down);
        accept(queue, "a");
        accept(queue, "b", "c");
        await().until(() -> down.attempts.get() > 0);

        var begun = System.nanoTime();
        assertThat(stopped(queue).isSuccess()).isTrue();

        assertThat(Duration.ofNanos(System.nanoTime() - begun)).isLessThan(FIVE_SECONDS);
        assertThat(kept).hasValue(3);
        assertThat(lost).hasValue(0);
        var up = Destination.up();
        flushed(queue(directory, up));
        assertThat(up.accepted).containsExactly("a", "b", "c");
    }

    @Test
    void aRequestStillUnansweredAtTheShutdownDeadlineIsKept() throws Exception {
        var never = new CompletableFuture<DeliveryResult>();
        var reached = new CountDownLatch(1);
        var queue = queue(directory, unbatched(1000, OverflowPolicy.FAIL), ONE_SEGMENT, (context, payload) -> {
            reached.countDown();
            return never;
        });
        accept(queue, "hung");
        await().until(() -> reached.getCount() == 0);

        assertThat(queue.drainAndStop(TimeBudget.of(Duration.ofMillis(50))).isSuccess()).isTrue();

        // The answer arrives after the next run has taken over the directory. It must neither reach into it
        // nor report a loss of what that run delivers.
        var down = new Destination();
        var next = queue(directory, down);
        never.complete(DeliveryResult.permanent("too late", PROV));
        await().until(() -> down.attempts.get() > 0);
        down.up.set(true);
        flushed(next);
        assertThat(down.accepted).containsExactly("hung");
        assertThat(lost).hasValue(0);
    }

    @Test
    void recoveredPayloadsKeepTheirTenantAndAreBatchedByIt() throws Exception {
        var batching = new DeliveryQueuePolicy(1000, 1, OverflowPolicy.FAIL,
                new BatchPolicy(1000, 1000, Duration.ofHours(1), List.of("x-tenant", "x-empty")), null);
        var queue = queue(directory, batching, ONE_SEGMENT, new Destination().consumer());
        var acme = new ClientMetadata(Optional.empty(),
                Map.of("x-tenant", List.of("acme", "é"), "x-empty", List.of(), "authorization", List.of("secret")));
        var other = new ClientMetadata(Optional.empty(), Map.of("x-tenant", List.of("other")));
        queue.offer(acme, named("a1"));
        queue.offer(other, named("o1"));
        queue.offer(acme, named("a2"));

        var crashed = crash();
        var up = Destination.up();
        flushed(queue(crashed, batching, ONE_SEGMENT, up.consumer()));

        assertThat(up.accepted).containsExactly("a1", "a2", "o1");
        assertThat(up.metadata).extracting(ClientMetadata::headers).containsExactly(
                Map.of("x-tenant", List.of("acme", "é"), "x-empty", List.of()), other.headers());
        assertThat(Files.readString(segments(directory).getFirst(), StandardCharsets.ISO_8859_1))
                .doesNotContain("secret");
    }

    @Test
    void whatWasRecoveredCountsAgainstTheCapacityUntilItIsDelivered() throws Exception {
        accept(queue(directory, new Destination()), "a", "b", "c", "d");

        var destination = new Destination();
        var restarted = queue(crash(), unbatched(5, OverflowPolicy.FAIL), ONE_SEGMENT, destination.consumer());

        assertThat(restarted.offer(ANYONE, named("e", "f"))).isInstanceOf(DeliveryResult.Rejected.class);
        destination.up.set(true);
        flushed(restarted);
        accept(restarted, "e", "f");
        flushed(restarted);
        assertThat(destination.accepted).containsExactly("a", "b", "c", "d", "e", "f");
    }

    @Test
    void aBacklogStoredUnderALargerRequestLimitIsDeliveredWithinTheNewOne() throws Exception {
        var queue = queue(directory, batchedUpTo(1000), ONE_SEGMENT, new Destination().consumer());
        accept(queue, "a", "b", "c", "d", "e");
        accept(queue, "f");

        // The destination takes no more than two spans, which is why the limit was lowered.
        var up = Destination.up();
        var restarted = queue(crash(), batchedUpTo(2), ONE_SEGMENT, (context, payload) -> payload.itemCount() > 2
                ? CompletableFuture.completedFuture(DeliveryResult.permanent("too large", PROV))
                : up.consumer().consume(context, payload));

        assertThat(flushed(restarted).isSuccess()).isTrue();
        assertThat(up.accepted).containsExactly("a", "b", "c", "d", "e", "f");
        assertThat(lost).hasValue(0);
    }

    @Test
    void whatWasEvictedOrRejectedDoesNotComeBack() throws Exception {
        var rejecting = new AtomicBoolean(true);
        var down = new Destination();
        var queue = queue(directory, unbatched(3, OverflowPolicy.DROP_OLDEST), ONE_SEGMENT, (context, payload) ->
                rejecting.getAndSet(false)
                        ? CompletableFuture.completedFuture(DeliveryResult.permanent("bad", PROV))
                        : down.consumer().consume(context, payload));
        accept(queue, "rejected");
        flushed(queue);
        accept(queue, "in-flight");
        await().until(() -> down.attempts.get() > 0);
        accept(queue, "evicted");
        accept(queue, "newer");
        accept(queue, "newest");
        assertThat(lost).hasValue(2);

        var up = Destination.up();
        flushed(queue(crash(), up));

        assertThat(up.accepted).containsExactly("in-flight", "newer", "newest");
    }

    @Test
    void diskSpaceIsFreedAsPayloadsAreDeliveredEvenBehindAStuckOne() throws Exception {
        var stuck = new CompletableFuture<DeliveryResult>();
        var delivered = new CopyOnWriteArrayList<String>();
        // Every segment is full after one payload.
        var queue = queue(directory, new DeliveryQueuePolicy(1000, 2, OverflowPolicy.FAIL, null, null), 1,
                (context, payload) -> {
                    if (names(payload).contains("stuck")) {
                        return stuck;
                    }
                    delivered.addAll(names(payload));
                    return CompletableFuture.completedFuture(ACCEPTED);
                });
        accept(queue, "stuck");
        for (var i = 0; i < 20; i++) {
            accept(queue, "payload-" + i);
        }
        await().until(() -> delivered.size() == 20);

        // The stuck payload's segment, and the one that new payloads go to.
        await().untilAsserted(() -> assertThat(segments(directory)).hasSizeLessThanOrEqualTo(2));

        stuck.complete(ACCEPTED);
        flushed(queue);
        stopped(queue);
        assertThat(segments(directory)).isEmpty();
    }

    @Test
    void aWriteCutShortByACrashCostsOnlyThatWrite() throws Exception {
        var queue = queue(directory, new Destination());
        accept(queue, "a");
        accept(queue, "b");
        var intact = Files.size(segments(directory).getFirst());
        accept(queue, "cut-short");
        var crashed = crash();
        try (var file = new RandomAccessFile(segments(crashed).getFirst().toFile(), "rw")) {
            file.setLength(file.length() - 3);
            assertThat(file.length()).isGreaterThan(intact);
        }

        var up = Destination.up();
        var restarted = queue(crashed, up);
        accept(restarted, "after");
        flushed(restarted);

        assertThat(up.accepted).containsExactly("a", "b", "after");
    }

    @Test
    void aFileWhoseContentAPowerLossTookDoesNotKeepTheQueueFromStarting() throws Exception {
        accept(queue(directory, new Destination()), "a");
        var crashed = crash();
        var segment = segments(crashed).getFirst();
        // File systems may record the length of a file before its content.
        Files.write(segment, new byte[(int) Files.size(segment)]);

        var up = Destination.up();
        var restarted = queue(crashed, up);
        accept(restarted, "after");
        flushed(restarted);

        assertThat(up.accepted).containsExactly("after");
    }

    @Test
    void aPayloadDamagedOnDiskIsReportedLostAndTheOthersAreDelivered() throws Exception {
        var queue = queue(directory, new Destination());
        accept(queue, "a");
        accept(queue, "damaged", "too");
        accept(queue, "c");
        var crashed = crash();
        var segment = segments(crashed).getFirst();
        var bytes = Files.readString(segment, StandardCharsets.ISO_8859_1);
        Files.writeString(segment, bytes.replace("damaged", "dAmaged"), StandardCharsets.ISO_8859_1);

        var up = Destination.up();
        var report = flushed(queue(crashed, up));

        assertThat(up.accepted).containsExactly("a", "c");
        assertThat(report.rejectedItems()).isEqualTo(2);
        assertThat(lost).hasValue(2);
    }

    @Test
    void aSubmissionThatCannotBeWrittenIsRefusedSoThatItsSenderKeepsIt() throws Exception {
        var destination = Destination.up();
        var queue = queue(directory, unbatched(1000, OverflowPolicy.FAIL), 1, destination.consumer());
        accept(queue, "a");
        flushed(queue);

        // The volume is gone when the next segment is due.
        var away = directory.resolveSibling("away");
        Files.move(directory, away);
        var refusal = queue.offer(ANYONE, named("b"));
        assertThat(refusal).isInstanceOfSatisfying(DeliveryResult.Rejected.class,
                rejected -> assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE));

        Files.move(away, directory);
        accept(queue, "b");
        assertThat(flushed(queue).isSuccess()).isTrue();
        assertThat(destination.accepted).containsExactly("a", "b");
        assertThat(lost).hasValue(0);
    }

    @Test
    void aSubmissionThatCannotBeWrittenEvictsNothing() throws Exception {
        var destination = new Destination();
        var queue = queue(directory, unbatched(2, OverflowPolicy.DROP_OLDEST), 1, destination.consumer());
        accept(queue, "in-flight");
        await().until(() -> destination.attempts.get() > 0);
        accept(queue, "waiting");

        var away = directory.resolveSibling("away");
        Files.move(directory, away);
        assertThat(queue.offer(ANYONE, named("new"))).isInstanceOf(DeliveryResult.Rejected.class);
        Files.move(away, directory);

        destination.up.set(true);
        flushed(queue);
        assertThat(destination.accepted).containsExactly("in-flight", "waiting");
        assertThat(lost).hasValue(0);
    }

    @Test
    void aSecondQueueCannotDeliverTheSameDirectory() {
        var queue = queue(directory, new Destination());
        accept(queue, "a");

        var second = new DeliveryQueue<>(unbatched(10, OverflowPolicy.FAIL), PATIENT, SPANS,
                new DiskStorage<>(directory, false, ONE_SEGMENT, NAMES), Destination.up().consumer(), PROV,
                QueueObserver.NONE);

        assertThatThrownBy(second::start).isInstanceOf(UncheckedIOException.class)
                .rootCause().hasMessageContaining("in use");
    }

    @Test
    void aFatalErrorKeepsThePayloadsAndFailsTheFlush() {
        var queue = queue(directory, unbatched(1000, OverflowPolicy.FAIL), ONE_SEGMENT, (context, payload) -> {
            throw new OutOfMemoryError("test");
        });
        accept(queue, "a");

        assertThat(flushed(queue).isSuccess()).isFalse();
        stopped(queue);

        var up = Destination.up();
        flushed(queue(directory, up));
        assertThat(up.accepted).containsExactly("a");
        assertThat(lost).hasValue(0);
    }

    @Test
    void concurrentSendersAndWorkersNeitherLoseNorRepeatAPayloadAcrossARestart() throws Exception {
        var names = IntStream.range(0, 4000).mapToObj(i -> "span-" + i).toList();
        var batching = new DeliveryQueuePolicy(100_000, 4, OverflowPolicy.FAIL,
                new BatchPolicy(20, 50, Duration.ofMillis(5), List.of()), null);
        var destination = Destination.up();
        var queue = queue(directory, batching, 4096, destination.consumer());
        var senders = new ArrayList<Thread>();
        for (var sender = 0; sender < 8; sender++) {
            var mine = names.subList(sender * 500, (sender + 1) * 500);
            senders.add(Thread.ofVirtual().start(() -> mine.forEach(name -> accept(queue, name))));
        }
        await().until(() -> destination.accepted.size() > 1000);
        destination.up.set(false);
        for (var sender : senders) {
            assertThat(sender.join(Duration.ofSeconds(30))).isTrue();
        }
        assertThat(stopped(queue).isSuccess()).isTrue();
        assertThat(lost).hasValue(0);

        destination.up.set(true);
        var restarted = queue(directory, batching, 4096, destination.consumer());
        assertThat(flushed(restarted).isSuccess()).isTrue();

        assertThat(destination.accepted).containsExactlyInAnyOrderElementsOf(names);
        stopped(restarted);
        assertThat(segments(directory)).isEmpty();
    }
}
