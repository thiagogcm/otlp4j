package dev.nthings.otlp4j.core.delivery.storage;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.policy.PersistencePolicy;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.PayloadCodec;
import dev.nthings.otlp4j.model.SignalData;
import java.io.Closeable;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Keeps payloads in files, so that they survive the process and do not occupy the heap: a payload costs
/// the heap only its place in the queue until a worker reads it back.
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
public final class DiskStorage<T extends SignalData> implements QueueStorage<T> {

    private static final Logger log = LoggerFactory.getLogger(DiskStorage.class);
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
    private boolean failing;

    private volatile boolean closed;

    /// Builds a storage that touches no file until it is opened.
    ///
    /// @param directory    the queue's own directory, created when missing
    /// @param fsync        whether [#commit] waits for the storage device
    /// @param segmentBytes the size at which a segment is followed by another
    /// @param codec        encodes the payloads
    public DiskStorage(Path directory, boolean fsync, long segmentBytes, PayloadCodec<T> codec) {
        this.directory = directory;
        this.fsync = fsync;
        this.segmentBytes = segmentBytes;
        this.codec = codec;
    }

    /// The storage of the queue that `owner` identifies by its component id and signal. Sixteen segments
    /// make up the capacity, so that finished payloads do not hold much space for long, within bounds that
    /// keep both the number of open files and the rate of new ones low.
    public static <T extends SignalData> DiskStorage<T> of(
            PersistencePolicy policy, long capacityBytes, QueueId owner, PayloadCodec<T> codec) {
        // The suffix also keeps an id such as ".." from naming another directory.
        var name = URLEncoder.encode(owner.exporter().toString(), StandardCharsets.UTF_8)
                + "." + owner.signal().name();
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
                    log.warn("the last {} bytes of {} are not a complete record and were skipped; a process that died"
                            + " while writing leaves at most one submission there, which it had not acknowledged, and"
                            + " a machine that lost power leaves what had not reached its storage device",
                            unreadable, path);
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
        if (directory.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            // Telemetry and the client headers stored with it are nobody else's to read.
            Files.createDirectories(directory,
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } else {
            Files.createDirectories(directory);
        }
        if (fsync && hasUnixView(directory)) {
            forceAncestors();
        }
    }

    /// Puts the way to the queue's directory on the device: the entries of every directory above it, up to
    /// the mount point. Those that existed count too, because an earlier start may have created them and
    /// ended before this.
    private void forceAncestors() throws IOException {
        var path = directory.toRealPath();
        var device = Files.getAttribute(path, "unix:dev");
        for (var parent = path.getParent();
                parent != null && Files.getAttribute(parent, "unix:dev").equals(device);
                parent = parent.getParent()) {
            try {
                forceEntries(parent);
            } catch (AccessDeniedException unreadable) {
                // No start of this queue created it: those can be read by their owner.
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
    public List<? extends StoredPayload<T>> store(List<WeighedPayload<T>> parts, ClientMetadata metadata)
            throws IOException {
        var encodedMetadata = SegmentRecord.encodeMetadata(metadata);
        var records = new ArrayList<SegmentRecord.Unwritten>(parts.size());
        for (var part : parts) {
            records.add(SegmentRecord.encode(encodedMetadata, part.encodedBy(codec), part.bytes(), part.items()));
        }
        return append(records, encodedMetadata.length);
    }

    /// Senders wait for each other here, since they write to one file, and nobody else waits for them.
    private synchronized List<OnDisk> append(List<SegmentRecord.Unwritten> records, int metadataLength)
            throws IOException {
        try {
            var segment = activeSegment();
            var position = segment.append(records);
            var stored = new ArrayList<OnDisk>(records.size());
            for (var record : records) {
                var payload = new OnDisk(segment, position, metadataLength, record.record());
                stored.add(payload);
                items.addAndGet(payload.items());
                position += record.length();
            }
            if (failing) {
                failing = false;
                log.info("writing to {} works again", directory);
            }
            return stored;
        } catch (IOException failure) {
            if (!failing) {
                // Every submission fails until the cause is gone, so only the first is worth a line.
                failing = true;
                log.warn("writing to {} fails; submissions are refused until it works", directory, failure);
            }
            throw failure;
        }
    }

    /// The segment to append to.
    private Segment activeSegment() throws IOException {
        if (lock == null) {
            throw new IOException("the exporter queue in " + directory + " is not open");
        }
        if (active != null && (active.size() >= segmentBytes || active.isUnforceable())) {
            retire(active);
        }
        if (active == null) {
            // The number is used up even if this fails, so that whatever is left of it is not in the way.
            var created = Segment.create(directory.resolve(SEGMENT.formatted(nextSegment++)));
            if (fsync) {
                try {
                    forceEntries(directory);
                } catch (IOException failure) {
                    // Nothing in it could be made durable. It is empty, so sealing it deletes it.
                    closeQuietly(created::seal);
                    throw failure;
                }
            }
            segments.add(created);
            active = created;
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

    /// Puts the entries of `parent` on the device, without which a power loss can take a new file or
    /// directory in it along with everything forced there. Does nothing on a platform that cannot open a
    /// directory to do so.
    private static void forceEntries(Path parent) throws IOException {
        if (!hasUnixView(parent)) {
            return;
        }
        try (var channel = FileChannel.open(parent, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static boolean hasUnixView(Path path) {
        return path.getFileSystem().supportedFileAttributeViews().contains("unix");
    }

    @Override
    public void commit(List<? extends StoredPayload<T>> stored) throws IOException {
        if (fsync) {
            // A submission is in one segment.
            var last = (OnDisk) stored.getLast();
            last.segment.forceThrough(last.end());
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
                log.warn("could not record in {} that a payload was finished; it is delivered again after a restart",
                        stored.segment, failure);
            }
            items.addAndGet(-stored.items());
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public synchronized long close() {
        closed = true;
        if (lock == null) {
            return 0;
        }
        if (active != null) {
            closeQuietly(() -> retire(active));
        }
        release();
        return items.get();
    }

    private void release() {
        active = null;
        segments.forEach(segment -> closeQuietly(() -> segment.close(fsync)));
        if (lock != null) {
            closeQuietly(lock::close);
            lock = null;
        }
    }

    private void closeQuietly(Closeable resource) {
        try {
            resource.close();
        } catch (IOException failure) {
            log.warn("could not close a file of {}", directory, failure);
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

        /// Where the record ends in the segment.
        long end() {
            return position + SegmentRecord.HEADER_LENGTH + metadataLength + record.payloadLength();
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
            if (!record.isIntact(payload)) {
                throw new IOException("a payload in " + segment + " is not what was written");
            }
            return codec.decode(ByteBuffer.wrap(payload), record.items());
        }
    }
}
