package dev.nthings.otlp4j.core.delivery;

import static dev.nthings.otlp4j.core.delivery.DeliverySupport.ANYONE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.FIVE_SECONDS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.QUEUE;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.SPANS;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.UNTRACKED;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.flushed;
import static dev.nthings.otlp4j.core.delivery.DeliverySupport.stopped;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.delivery.storage.DiskStorage;
import dev.nthings.otlp4j.core.delivery.storage.QueueStorage;
import dev.nthings.otlp4j.core.delivery.storage.StoredPayload;
import dev.nthings.otlp4j.core.delivery.storage.WeighedPayload;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.PersistencePolicy;
import dev.nthings.otlp4j.core.policy.QueuePolicy;
import dev.nthings.otlp4j.core.policy.RedeliveryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
/// A crash is a copy of the queue's files taken while the queue runs: that is all a killed process
/// leaves. Capacities are in spans, and a payload's spans carry its name.
@Timeout(60)
class PersistentQueueTest {

    private static final RedeliveryPolicy PATIENT = RedeliveryPolicy.defaults()
            .withBackoff(new BackoffPolicy(Duration.ofMillis(5), 1.0, 0.0, Duration.ofMillis(5)))
            .withoutTimeLimit();
    private static final DeliveryResult ACCEPTED = DeliveryResult.accepted();
    private static final DeliveryResult OUTAGE = DeliveryResult.retryable("outage");
    /// The size of a segment, the smallest there is because the capacities are small too.
    private static final int SEGMENT_BYTES = 1024 * 1024;

    /// Stores no more than the names, so that a test writes one segment.
    private static final PayloadCodec<TracesData> NAMES = storing(0);
    /// Fills a segment with every payload.
    private static final PayloadCodec<TracesData> FULL_SEGMENTS = storing(SEGMENT_BYTES);

    /// Where the queues keep their files, as an application configures it.
    @TempDir
    Path directory;

    private final List<DeliveryQueue<TracesData>> running = new ArrayList<>();
    private final DeliverySupport.Measured measured = new DeliverySupport.Measured();

    @AfterEach
    void stop() {
        running.forEach(DeliverySupport::stopped);
    }

    /// Stores the span names of a payload, one per line, and fills up `atLeast` bytes with empty lines.
    private static PayloadCodec<TracesData> storing(int atLeast) {
        return new PayloadCodec<>() {
            @Override
            public ByteBuffer encode(Payload<TracesData> payload) {
                var names = String.join("\n", names(payload));
                var filled = names + "\n".repeat(Math.max(0, atLeast - names.length()));
                return ByteBuffer.wrap(filled.getBytes(StandardCharsets.UTF_8));
            }

            @Override
            public Payload<TracesData> decode(ByteBuffer bytes, long itemCount) {
                // Leaves out the empty lines at the end.
                return named(StandardCharsets.UTF_8.decode(bytes).toString().split("\n"));
            }
        };
    }

    private static Payload<TracesData> named(String... names) {
        return Payload.of(TracesData.of(Resource.EMPTY, InstrumentationScope.of("lib"),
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
                    return OUTAGE;
                }
                accepted.addAll(names(payload));
                metadata.add(context.metadata());
                return ACCEPTED;
            };
        }
    }

    private static QueueStorage<TracesData> disk(
            Path directory, QueuePolicy policy, PayloadCodec<TracesData> codec) {
        return DiskStorage.of(PersistencePolicy.in(directory).withFsync(), policy.capacityBytes(), QUEUE, codec);
    }

    private DeliveryQueue<TracesData> queue(
            Path directory, QueuePolicy policy, PayloadCodec<TracesData> codec, SignalConsumer<TracesData> next) {
        var queue = new DeliveryQueue<>(
                policy, UNTRACKED, SPANS, disk(directory, policy, codec), next, QUEUE, measured.metrics());
        running.add(queue);
        queue.start();
        return queue;
    }

    /// A disk that takes until it is told to go on.
    private static final class SlowDisk implements QueueStorage<TracesData> {

        private final QueueStorage<TracesData> disk;
        final CountDownLatch writing = new CountDownLatch(1);
        final CountDownLatch goOn = new CountDownLatch(1);

        SlowDisk(QueueStorage<TracesData> disk) {
            this.disk = disk;
        }

        @Override
        public boolean isDurable() {
            return true;
        }

        @Override
        public List<Recovered<TracesData>> open() throws IOException {
            return disk.open();
        }

        @Override
        public List<? extends StoredPayload<TracesData>> store(
                List<WeighedPayload<TracesData>> parts, ClientMetadata metadata) throws IOException {
            if (names(parts.getFirst().payload()).contains("slow")) {
                writing.countDown();
                try {
                    goOn.await();
                } catch (InterruptedException interrupted) {
                    throw new IOException(interrupted);
                }
            }
            return disk.store(parts, metadata);
        }

        @Override
        public void commit(List<? extends StoredPayload<TracesData>> stored) throws IOException {
            disk.commit(stored);
        }

        @Override
        public void remove(List<? extends StoredPayload<TracesData>> finished) {
            disk.remove(finished);
        }

        @Override
        public boolean isClosed() {
            return disk.isClosed();
        }

        @Override
        public long close() {
            return disk.close();
        }
    }

    private DeliveryQueue<TracesData> queue(SlowDisk disk, QueuePolicy policy, Destination destination) {
        var queue = new DeliveryQueue<>(
                policy, UNTRACKED, SPANS, disk, destination.consumer(), QUEUE, measured.metrics());
        running.add(queue);
        queue.start();
        return queue;
    }

    private static CompletableFuture<DeliveryResult> offering(DeliveryQueue<TracesData> queue, String... names) {
        var answer = new CompletableFuture<DeliveryResult>();
        Thread.ofVirtual().start(() -> answer.complete(queue.offer(ANYONE, named(names))));
        return answer;
    }

    private DeliveryQueue<TracesData> queue(Path directory, Destination destination) {
        return queue(directory, unbatched(1000, OverflowPolicy.FAIL), NAMES, destination.consumer());
    }

    private static QueuePolicy unbatched(long capacity, OverflowPolicy overflow) {
        return new QueuePolicy(capacity, 1, overflow, null, PATIENT, null);
    }

    private static QueuePolicy batchedUpTo(long maxBytes) {
        return new QueuePolicy(1000, 1, OverflowPolicy.FAIL,
                new BatchPolicy(maxBytes, maxBytes, Duration.ofHours(1), Set.of()), PATIENT, null);
    }

    private static void accept(DeliveryQueue<TracesData> queue, String... names) {
        assertThat(queue.offer(ANYONE, named(names))).isInstanceOf(DeliveryResult.Accepted.class);
    }

    /// What a process killed now would leave.
    private Path crash() throws IOException {
        var copy = Files.createTempDirectory(directory, "crash");
        var files = Files.createDirectory(ofQueue(copy));
        for (var file : files(directory)) {
            Files.copy(file, files.resolve(file.getFileName()));
        }
        return copy;
    }

    /// Where the queue keeps its files in `directory`.
    private static Path ofQueue(Path directory) {
        return directory.resolve("test.traces");
    }

    private static List<Path> files(Path directory) throws IOException {
        try (var files = Files.list(ofQueue(directory))) {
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
        assertThat(measured.lost()).isZero();
        var up = Destination.up();
        flushed(queue(directory, up));
        assertThat(up.accepted).containsExactly("a", "b", "c");
    }

    @Test
    void aRequestStillUnansweredAtTheShutdownDeadlineIsKept() throws Exception {
        var never = new CompletableFuture<DeliveryResult>();
        var reached = new CountDownLatch(1);
        var queue = queue(directory, unbatched(1000, OverflowPolicy.FAIL), NAMES, (context, payload) -> {
            reached.countDown();
            return never.join();
        });
        accept(queue, "hung");
        await().until(() -> reached.getCount() == 0);

        assertThat(queue.drainAndStop(TimeBudget.of(Duration.ofMillis(50))).isSuccess()).isTrue();

        // The answer arrives after the next run has taken over the directory. It must neither reach into it
        // nor report a loss of what that run delivers.
        var down = new Destination();
        var next = queue(directory, down);
        never.complete(DeliveryResult.permanent("too late"));
        await().until(() -> down.attempts.get() > 0);
        down.up.set(true);
        flushed(next);
        assertThat(down.accepted).containsExactly("hung");
        assertThat(measured.lost()).isZero();
    }

    @Test
    void recoveredPayloadsKeepTheirTenantAndAreBatchedByIt() throws Exception {
        var batching = new QueuePolicy(1000, 1, OverflowPolicy.FAIL,
                new BatchPolicy(1000, 1000, Duration.ofHours(1), Set.of("x-tenant")), PATIENT, null);
        var queue = queue(directory, batching, NAMES, new Destination().consumer());
        var acme = new ClientMetadata(
                Map.of("x-tenant", List.of("acme", "é"), "authorization", List.of("secret")));
        var other = new ClientMetadata(Map.of("x-tenant", List.of("other")));
        queue.offer(ConsumeContext.of(acme, Deadline.never()), named("a1"));
        queue.offer(ConsumeContext.of(other, Deadline.never()), named("o1"));
        queue.offer(ConsumeContext.of(acme, Deadline.never()), named("a2"));

        var crashed = crash();
        var up = Destination.up();
        flushed(queue(crashed, batching, NAMES, up.consumer()));

        assertThat(up.accepted).containsExactly("a1", "a2", "o1");
        assertThat(up.metadata).extracting(ClientMetadata::headers).containsExactly(
                Map.of("x-tenant", List.of("acme", "é")), other.headers());
        assertThat(Files.readString(segments(directory).getFirst(), StandardCharsets.ISO_8859_1))
                .doesNotContain("secret");
    }

    @Test
    void whatWasRecoveredCountsAgainstTheCapacityUntilItIsDelivered() throws Exception {
        accept(queue(directory, new Destination()), "a", "b", "c", "d");

        var destination = new Destination();
        var restarted = queue(crash(), unbatched(5, OverflowPolicy.FAIL), NAMES, destination.consumer());

        assertThat(restarted.offer(ANYONE, named("e", "f"))).isInstanceOf(DeliveryResult.Rejected.class);
        destination.up.set(true);
        flushed(restarted);
        accept(restarted, "e", "f");
        flushed(restarted);
        assertThat(destination.accepted).containsExactly("a", "b", "c", "d", "e", "f");
    }

    @Test
    void aBacklogStoredUnderALargerRequestLimitIsDeliveredWithinTheNewOne() throws Exception {
        var queue = queue(directory, batchedUpTo(1000), NAMES, new Destination().consumer());
        accept(queue, "a", "b", "c", "d", "e");
        accept(queue, "f");

        // The destination takes no more than two spans, which is why the limit was lowered.
        var up = Destination.up();
        var restarted = queue(crash(), batchedUpTo(2), NAMES, (context, payload) -> payload.itemCount() > 2
                ? DeliveryResult.permanent("too large")
                : up.consumer().consume(context, payload));

        assertThat(flushed(restarted).isSuccess()).isTrue();
        assertThat(up.accepted).containsExactly("a", "b", "c", "d", "e", "f");
        assertThat(measured.lost()).isZero();
    }

    @Test
    void aRedeliveryDoesNotRepeatTheRequestsOfThePayloadThatHadArrived() throws Exception {
        accept(queue(directory, batchedUpTo(1000), NAMES, new Destination().consumer()), "a", "b", "c", "d", "e");

        var up = Destination.up();
        var attempts = new AtomicLong();
        var restarted = queue(crash(), batchedUpTo(2), NAMES, (context, payload) ->
                attempts.incrementAndGet() % 2 == 0 ? OUTAGE : up.consumer().consume(context, payload));

        assertThat(flushed(restarted).isSuccess()).isTrue();
        assertThat(up.accepted).containsExactly("a", "b", "c", "d", "e");
    }

    @Test
    void whatWasEvictedOrRejectedDoesNotComeBack() throws Exception {
        var rejecting = new AtomicBoolean(true);
        var down = new Destination();
        var queue = queue(directory, unbatched(3, OverflowPolicy.DROP_OLDEST), NAMES, (context, payload) ->
                rejecting.getAndSet(false)
                        ? DeliveryResult.permanent("bad")
                        : down.consumer().consume(context, payload));
        accept(queue, "rejected");
        flushed(queue);
        accept(queue, "in-flight");
        await().until(() -> down.attempts.get() > 0);
        accept(queue, "evicted");
        accept(queue, "newer");
        accept(queue, "newest");
        assertThat(measured.lost()).isEqualTo(2);

        var up = Destination.up();
        flushed(queue(crash(), up));

        assertThat(up.accepted).containsExactly("in-flight", "newer", "newest");
    }

    @Test
    void diskSpaceIsFreedAsPayloadsAreDeliveredEvenBehindAStuckOne() throws Exception {
        var stuck = new CompletableFuture<DeliveryResult>();
        var delivered = new CopyOnWriteArrayList<String>();
        var queue = queue(directory, new QueuePolicy(1000, 2, OverflowPolicy.FAIL, null, PATIENT, null), FULL_SEGMENTS,
                (context, payload) -> {
                    if (names(payload).contains("stuck")) {
                        return stuck.join();
                    }
                    delivered.addAll(names(payload));
                    return ACCEPTED;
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
        assertThat(measured.lost()).isEqualTo(2);
    }

    @Test
    void aSubmissionThatCannotBeWrittenIsRefusedSoThatItsSenderKeepsIt() throws Exception {
        var destination = Destination.up();
        var queue = queue(directory, unbatched(1000, OverflowPolicy.FAIL), FULL_SEGMENTS, destination.consumer());
        accept(queue, "a");
        flushed(queue);

        // The volume is gone when the next segment is due.
        var away = directory.resolve("away");
        Files.move(ofQueue(directory), away);
        var refusal = queue.offer(ANYONE, named("b"));
        assertThat(refusal).isInstanceOfSatisfying(DeliveryResult.Rejected.class,
                rejected -> assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE));

        Files.move(away, ofQueue(directory));
        accept(queue, "b");
        assertThat(flushed(queue).isSuccess()).isTrue();
        assertThat(destination.accepted).containsExactly("a", "b");
        assertThat(measured.lost()).isZero();
    }

    @Test
    void aSubmissionThatCannotBeWrittenEvictsNothing() throws Exception {
        var destination = new Destination();
        var queue = queue(directory, unbatched(2, OverflowPolicy.DROP_OLDEST), FULL_SEGMENTS, destination.consumer());
        accept(queue, "in-flight");
        await().until(() -> destination.attempts.get() > 0);
        accept(queue, "waiting");

        var away = directory.resolve("away");
        Files.move(ofQueue(directory), away);
        assertThat(queue.offer(ANYONE, named("new"))).isInstanceOf(DeliveryResult.Rejected.class);
        Files.move(away, ofQueue(directory));

        destination.up.set(true);
        flushed(queue);
        assertThat(destination.accepted).containsExactly("in-flight", "waiting");
        assertThat(measured.lost()).isZero();
    }

    @Test
    void aSlowWriteHoldsUpNobodyElseAndKeepsItsRoom() throws Exception {
        var policy = unbatched(3, OverflowPolicy.FAIL);
        var disk = new SlowDisk(disk(directory, policy, NAMES));
        var destination = Destination.up();
        var queue = queue(disk, policy, destination);
        var slow = offering(queue, "slow", "b");
        disk.writing.await();

        assertThat(queue.offer(ANYONE, named("c", "d"))).isInstanceOf(DeliveryResult.Rejected.class);
        accept(queue, "e");
        assertThat(flushed(queue).isSuccess()).isTrue();
        assertThat(destination.accepted).containsExactly("e");
        assertThat(queue.heldBytes()).isZero();

        disk.goOn.countDown();
        assertThat(slow.get()).isInstanceOf(DeliveryResult.Accepted.class);
        flushed(queue);
        accept(queue, "f", "g", "h");
        flushed(queue);
        assertThat(destination.accepted).containsExactly("e", "slow", "b", "f", "g", "h");
    }

    @Test
    void aPayloadEvictsOthersOnlyOnceItIsWritten() throws Exception {
        var policy = unbatched(3, OverflowPolicy.DROP_OLDEST);
        var disk = new SlowDisk(disk(directory, policy, NAMES));
        var destination = new Destination();
        var queue = queue(disk, policy, destination);
        accept(queue, "in-flight");
        await().until(() -> destination.attempts.get() > 0);
        accept(queue, "oldest");
        accept(queue, "newer");
        var slow = offering(queue, "slow");
        disk.writing.await();
        assertThat(measured.lost()).isZero();
        assertThat(queue.heldBytes()).isEqualTo(3);

        disk.goOn.countDown();
        assertThat(slow.get()).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(measured.lost()).isEqualTo(1);
        assertThat(queue.heldBytes()).isEqualTo(3);
        destination.up.set(true);
        flushed(queue);
        assertThat(destination.accepted).containsExactly("in-flight", "newer", "slow");
    }

    @Test
    void aPayloadIsDiscardedWhenWorkersTookWhatItWasToEvict() throws Exception {
        var hung = new CompletableFuture<DeliveryResult>();
        var taken = new AtomicLong();
        var policy = new QueuePolicy(2, 1, OverflowPolicy.DROP_OLDEST,
                new BatchPolicy(2, 2, Duration.ofHours(1), Set.of()), PATIENT, null);
        var disk = new SlowDisk(disk(directory, policy, NAMES));
        var queue = new DeliveryQueue<>(policy, UNTRACKED, SPANS, disk, (context, payload) -> {
            taken.incrementAndGet();
            return hung.join();
        }, QUEUE, measured.metrics());
        running.add(queue);
        queue.start();
        accept(queue, "filling");
        var slow = offering(queue, "slow", "too");
        disk.writing.await();
        // Closes the batch.
        Thread.ofVirtual().start(() -> flushed(queue));
        await().until(() -> taken.get() == 1);

        disk.goOn.countDown();
        assertThat(slow.get()).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(measured.lost()).isEqualTo(2);
        var up = Destination.up();
        flushed(queue(crash(), up));
        assertThat(up.accepted).containsExactly("filling");
        hung.complete(ACCEPTED);
        flushed(queue);
    }

    @Test
    void whatIsBeingWrittenAtTheShutdownIsLeftToTheNextStart() throws Exception {
        var policy = unbatched(10, OverflowPolicy.FAIL);
        var disk = new SlowDisk(disk(directory, policy, NAMES));
        var queue = queue(disk, policy, Destination.up());
        var slow = offering(queue, "slow");
        disk.writing.await();
        var stopping = Thread.ofVirtual().start(() -> stopped(queue));
        await().until(() -> queue.offer(ANYONE, named("late")) instanceof DeliveryResult.Rejected);
        assertThat(stopping.isAlive()).isTrue();

        disk.goOn.countDown();
        assertThat(slow.get()).isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(stopping.join(FIVE_SECONDS)).isTrue();
        assertThat(measured.lost()).isZero();

        var up = Destination.up();
        flushed(queue(directory, up));
        assertThat(up.accepted).contains("slow");
    }

    @Test
    void anInterruptedSenderDamagesNothing() throws Exception {
        var destination = Destination.up();
        var queue = queue(directory, unbatched(1000, OverflowPolicy.FAIL), FULL_SEGMENTS, destination.consumer());
        accept(queue, "first");
        Thread.currentThread().interrupt();
        var answer = queue.offer(ANYONE, named("interrupted"));
        assertThat(Thread.interrupted()).isTrue();
        accept(queue, "after");
        flushed(queue);

        assertThat(destination.accepted).startsWith("first").endsWith("after")
                .hasSize(answer instanceof DeliveryResult.Accepted ? 3 : 2);
    }

    @Test
    void aSecondQueueCannotDeliverTheSameDirectory() {
        var queue = queue(directory, new Destination());
        accept(queue, "a");

        var policy = unbatched(10, OverflowPolicy.FAIL);
        var second = new DeliveryQueue<>(policy, UNTRACKED, SPANS, disk(directory, policy, NAMES),
                Destination.up().consumer(), QUEUE, new DeliverySupport.Measured().metrics());

        assertThatThrownBy(second::start).isInstanceOf(UncheckedIOException.class)
                .rootCause().hasMessageContaining("in use");
    }

    @Test
    void concurrentSendersAndWorkersNeitherLoseNorRepeatAPayloadAcrossARestart() throws Exception {
        var names = IntStream.range(0, 4000).mapToObj(i -> "span-" + i).toList();
        var batching = new QueuePolicy(100_000, 4, OverflowPolicy.FAIL,
                new BatchPolicy(20, 50, Duration.ofMillis(5), Set.of()), PATIENT, null);
        var destination = Destination.up();
        // Some thirty segments.
        var codec = storing(SEGMENT_BYTES / 128);
        var queue = queue(directory, batching, codec, destination.consumer());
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
        assertThat(measured.lost()).isZero();

        destination.up.set(true);
        var restarted = queue(directory, batching, codec, destination.consumer());
        assertThat(flushed(restarted).isSuccess()).isTrue();

        assertThat(destination.accepted).containsExactlyInAnyOrderElementsOf(names);
        stopped(restarted);
        assertThat(segments(directory)).isEmpty();
    }
}
