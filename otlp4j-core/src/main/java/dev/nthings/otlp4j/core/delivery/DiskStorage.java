package dev.nthings.otlp4j.core.delivery;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.policy.PersistencePolicy;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import java.io.Closeable;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/// Keeps payloads in files, so that they survive the process and do not occupy the heap: a payload costs
/// the heap only its place in the [Backlog] until a worker reads it back.
///
/// The files are [Segment]s in a directory of the queue's own. New payloads go to the newest segment,
/// and a segment that has reached `segmentBytes` is followed by another. A segment is deleted when the
/// queue has finished with everything in it, whatever happens to older ones, so one payload that is
/// redelivered for hours holds back one segment and not everything behind it. The files can therefore
/// take up more than the queue's capacity, by the finished payloads of segments that still hold a waiting
/// one.
///
/// A lock file keeps a second queue, of this process or another, out of the directory: both would deliver
/// everything in it.
final class DiskStorage<T> implements QueueStorage<T> {

    private static final System.Logger LOG = System.getLogger(DiskStorage.class.getName());
    private static final String LOCK = "lock";
    private static final String SEGMENT = "%019d.segment";
    private static final String SEGMENT_PATTERN = "\\d{19}\\.segment";
    private static final long MIB = 1024 * 1024;

    private final Path directory;
    private final boolean fsync;
    private final long segmentBytes;
    private final PayloadCodec<T> codec;
    /// The segments that exist, all but the active one sealed.
    private final Set<Segment> segments = ConcurrentHashMap.newKeySet();
    private final AtomicLong items = new AtomicLong();

    // Guarded by `this`.
    private @Nullable FileChannel lock;
    private @Nullable Segment active;
    private long nextSegment;
    /// The bytes ever appended, which orders appends against calls to [#commit].
    private long appended;
    /// The part of `appended` that may never reach the device, because forcing it failed.
    private long unforceable;
    private boolean failing;

    /// Held while waiting for the device, never while appending. Taken before `this`. It is fair so that
    /// the sender served first cannot return and wait for the device again ahead of those it could share
    /// that wait with.
    private final ReentrantLock forcing = new ReentrantLock(true);
    /// The part of `appended` that is on the device. Guarded by `forcing`.
    private long forced;

    /// Builds a storage that touches no file until it is opened.
    ///
    /// @param directory    the queue's own directory, created when missing
    /// @param fsync        whether [#commit] waits for the storage device
    /// @param segmentBytes the size at which a segment is followed by another
    /// @param codec        encodes the payloads
    DiskStorage(Path directory, boolean fsync, long segmentBytes, PayloadCodec<T> codec) {
        this.directory = directory;
        this.fsync = fsync;
        this.segmentBytes = segmentBytes;
        this.codec = codec;
    }

    /// The storage of the queue that `owner` identifies by its component id and signal. Sixteen segments
    /// make up the capacity, so that finished payloads do not hold much space for long, within bounds that
    /// keep both the number of open files and the rate of new ones low.
    static <T> DiskStorage<T> of(
            PersistencePolicy policy, long capacityBytes, Provenance owner, PayloadCodec<T> codec) {
        // The suffix also keeps an id such as ".." from naming another directory.
        var name = URLEncoder.encode(owner.componentId().toString(), StandardCharsets.UTF_8)
                + "." + owner.signal().signalName();
        return new DiskStorage<>(policy.directory().resolve(name), policy.fsync(),
                Math.clamp(capacityBytes / 16, MIB, 64 * MIB), codec);
    }

    @Override
    public boolean isDurable() {
        return true;
    }

    @Override
    public synchronized List<Recovered<T>> open() throws IOException {
        createDirectory();
        lock = lock();
        try {
            var recovered = new ArrayList<Recovered<T>>();
            for (var path : existingSegments()) {
                var unreadable = Segment.recover(path, (segment, position, record, metadata) -> {
                    segments.add(segment);
                    items.addAndGet(record.items());
                    recovered.add(new Recovered<>(
                            new OnDisk(segment, position, metadata.length, record),
                            SegmentRecord.decodeMetadata(metadata)));
                });
                if (unreadable > 0) {
                    LOG.log(System.Logger.Level.WARNING, "the last " + unreadable + " bytes of " + path
                            + " are not a complete record and were skipped; a process that died while writing"
                            + " leaves at most one submission there, which it had not acknowledged");
                }
                nextSegment = numberOf(path) + 1;
            }
            return recovered;
        } catch (IOException | RuntimeException failure) {
            release();
            throw failure;
        }
    }

    private void createDirectory() throws IOException {
        var missing = new ArrayList<Path>();
        for (var path = directory.toAbsolutePath(); path != null && !Files.exists(path); path = path.getParent()) {
            missing.add(path);
        }
        if (directory.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            // Telemetry and the client headers stored with it are nobody else's to read.
            Files.createDirectories(directory,
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } else {
            Files.createDirectories(directory);
        }
        if (fsync) {
            for (var created : missing) {
                forceEntries(created.getParent());
            }
        }
    }

    private FileChannel lock() throws IOException {
        var channel = FileChannel.open(
                directory.resolve(LOCK), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            if (channel.tryLock() != null) {
                return channel;
            }
        } catch (OverlappingFileLockException heldByThisProcess) {
            // Reported below like a lock another process holds.
        } catch (IOException unsupported) {
            channel.close();
            throw unsupported;
        }
        channel.close();
        throw new IOException("the exporter queue in " + directory + " is in use by another running exporter");
    }

    private List<Path> existingSegments() throws IOException {
        try (var files = Files.list(directory)) {
            return files.filter(path -> path.getFileName().toString().matches(SEGMENT_PATTERN)).sorted().toList();
        }
    }

    private static long numberOf(Path segment) {
        var name = segment.getFileName().toString();
        return Long.parseLong(name.substring(0, name.indexOf('.')));
    }

    @Override
    public Prepared<T> prepare(List<WeighedPayload<T>> parts, ClientMetadata metadata) {
        var encodedMetadata = SegmentRecord.encodeMetadata(metadata);
        var records = parts.stream()
                .map(part -> SegmentRecord.encode(
                        encodedMetadata, codec.encode(part.payload()), part.bytes(), part.items()))
                .toList();
        return () -> store(records, encodedMetadata.length);
    }

    private synchronized List<OnDisk> store(List<byte[]> records, int metadataLength) throws IOException {
        try {
            var segment = activeSegment();
            var position = segment.append(records);
            var stored = new ArrayList<OnDisk>(records.size());
            for (var record : records) {
                var payload = new OnDisk(segment, position, metadataLength, SegmentRecord.read(record));
                stored.add(payload);
                items.addAndGet(payload.items());
                position += record.length;
                appended += record.length;
            }
            if (failing) {
                failing = false;
                LOG.log(System.Logger.Level.INFO, "writing to " + directory + " works again");
            }
            return stored;
        } catch (IOException failure) {
            if (!failing) {
                // Every submission fails until the cause is gone, so only the first is worth a line.
                failing = true;
                LOG.log(System.Logger.Level.WARNING,
                        "writing to " + directory + " fails; submissions are refused until it works", failure);
            }
            throw failure;
        }
    }

    /// The segment to append to. The one before it is on the device before it is left, so that forcing the
    /// active segment is enough to commit everything.
    private Segment activeSegment() throws IOException {
        if (lock == null) {
            throw new IOException("the exporter queue in " + directory + " is not open");
        }
        if (active != null && active.size() >= segmentBytes) {
            if (fsync) {
                force(active);
            }
            retire(active);
        }
        if (active == null) {
            active = Segment.create(directory.resolve(SEGMENT.formatted(nextSegment)));
            nextSegment++;
            segments.add(active);
            if (fsync) {
                forceEntries(directory);
            }
        }
        return active;
    }

    /// Stops appending to `segment`, the active one.
    private void retire(Segment segment) throws IOException {
        active = null;
        if (segment.seal()) {
            segments.remove(segment);
        }
    }

    /// Forces `segment`. After a failure the system may report the next attempt as successful without
    /// having written the data, so nothing more goes to that file and what it holds stays uncommitted.
    private void force(Segment segment) throws IOException {
        try {
            segment.force();
        } catch (IOException failure) {
            synchronized (this) {
                unforceable = appended;
                if (active == segment) {
                    retire(segment);
                }
            }
            throw failure;
        }
    }

    /// Puts the entries of `parent` on the device, without which a power loss can take a new file or
    /// directory in it along with everything forced there. Not every platform can open a directory to do so.
    private static void forceEntries(Path parent) throws IOException {
        FileChannel channel;
        try {
            channel = FileChannel.open(parent, StandardOpenOption.READ);
        } catch (IOException unsupported) {
            return;
        }
        try (channel) {
            channel.force(true);
        }
    }

    /// Waits for the device. Senders that arrive while one waits are served together by the next wait.
    @Override
    public void commit() throws IOException {
        if (!fsync) {
            return;
        }
        long target;
        synchronized (this) {
            target = appended;
        }
        forcing.lock();
        try {
            forceThrough(target);
        } finally {
            forcing.unlock();
        }
    }

    /// Forces at least the first `target` appended bytes. Called holding `forcing`.
    private void forceThrough(long target) throws IOException {
        Segment segment;
        long through;
        synchronized (this) {
            if (target <= unforceable) {
                throw new IOException("the storage device under " + directory + " failed to take what was written");
            }
            segment = active;
            through = appended;
        }
        if (forced < target && segment != null) {
            force(segment);
            forced = through;
        }
    }

    @Override
    public void remove(List<? extends StoredPayload<T>> finished) {
        for (var payload : finished) {
            var stored = (OnDisk) payload;
            try {
                if (stored.segment.finish(stored.position)) {
                    segments.remove(stored.segment);
                }
            } catch (IOException failure) {
                LOG.log(System.Logger.Level.WARNING, "could not record in " + stored.segment
                        + " that a payload was finished; it is delivered again after a restart", failure);
            }
            items.addAndGet(-stored.items());
        }
    }

    @Override
    public long close() {
        forcing.lock();
        try {
            return closeForced();
        } finally {
            forcing.unlock();
        }
    }

    /// Closes the storage once nothing it acknowledged is left to force. Called holding `forcing`.
    private synchronized long closeForced() {
        if (lock == null) {
            return 0;
        }
        try {
            if (fsync && forced < appended) {
                forceThrough(appended);
            }
            if (active != null) {
                retire(active);
            }
        } catch (IOException failure) {
            LOG.log(System.Logger.Level.WARNING, "could not finish writing to " + directory, failure);
        }
        release();
        return items.get();
    }

    private void release() {
        active = null;
        segments.forEach(segment -> closeQuietly(segment::close));
        if (lock != null) {
            closeQuietly(lock::close);
            lock = null;
        }
    }

    private void closeQuietly(Closeable resource) {
        try {
            resource.close();
        } catch (IOException failure) {
            LOG.log(System.Logger.Level.WARNING, "could not close a file of " + directory, failure);
        }
    }

    @Override
    public String toString() {
        return "DiskStorage(" + directory + ")";
    }

    /// Where a payload is. The backlog holds one of these per waiting payload, so it is small.
    private final class OnDisk implements StoredPayload<T> {

        private final Segment segment;
        private final long position;
        private final int metadataLength;
        private final SegmentRecord record;

        OnDisk(Segment segment, long position, int metadataLength, SegmentRecord record) {
            this.segment = segment;
            this.position = position;
            this.metadataLength = metadataLength;
            this.record = record;
        }

        @Override
        public long bytes() {
            return record.bytes();
        }

        @Override
        public long items() {
            return record.items();
        }

        @Override
        public Payload<T> load() throws IOException {
            var payload = segment.read(
                    position + SegmentRecord.HEADER_LENGTH + metadataLength, record.payloadLength());
            if (SegmentRecord.crc(payload, 0, payload.length) != record.payloadCrc()) {
                throw new IOException("a payload in " + segment + " is not what was written");
            }
            return codec.decode(ByteBuffer.wrap(payload), record.items());
        }
    }
}
