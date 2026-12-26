package dev.nthings.otlp4j.core.delivery.storage;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/// One file of a [DiskStorage]: a run of [SegmentRecord]s, appended until the segment is sealed.
///
/// Finishing a payload overwrites one byte of its record, so a segment alone says which of its payloads
/// still wait, and it is deleted as soon as it is sealed and none does.
///
/// The file is a [RandomAccessFile] because its operations ignore interruption. Interrupting a thread in
/// the middle of a [java.nio.channels.FileChannel] operation closes the channel, and one interrupted
/// sender would take the queue down with it. An open file has one position, so threads that read at the
/// same time each open it for themselves, and wait neither for each other nor for an append.
///
/// Thread-safe.
final class Segment {

    /// The name of the format and its version, which starts every segment.
    private static final byte[] FORMAT = {'O', 'T', 'L', 'P', '4', 'J', 'Q', 1};
    private static final int SCAN_BUFFER = 64 * 1024;

    /// Told of each payload that still waits in a segment left by an earlier run.
    @FunctionalInterface
    interface Visitor {
        void waiting(Segment segment, long position, SegmentRecord record, byte[] metadata);
    }

    private final Path path;
    /// For writing.
    private final RandomAccessFile file;
    /// The file opened for reading and not in use, kept for the next read.
    private final AtomicReference<@Nullable RandomAccessFile> idleReader = new AtomicReference<>();
    /// Where the next record goes.
    private long end;
    private int waiting;
    private boolean sealed;
    private volatile boolean closed;
    /// Whether the file is gone, because nothing in it waits any more.
    private boolean discarded;
    /// How much of the file is known to be on the storage device.
    private long forced;
    /// Whether the device failed to take what was written after `forced`.
    private boolean unforceable;

    /// Held while waiting for the device, never while appending, and taken before `this`. It is fair so that
    /// the sender served first cannot return and wait for the device again ahead of those it could share that
    /// wait with.
    private final ReentrantLock forcing = new ReentrantLock(true);

    private Segment(Path path, long end) throws IOException {
        this.path = path;
        this.file = new RandomAccessFile(path.toFile(), "rw");
        this.end = end;
    }

    /// Starts an empty segment at `path`, where no file may exist.
    static Segment create(Path path) throws IOException {
        var segment = new Segment(path, FORMAT.length);
        try {
            segment.file.write(FORMAT);
        } catch (IOException failure) {
            segment.discard();
            throw failure;
        }
        return segment;
    }

    /// Opens a segment an earlier run left, sealed, and reports every payload that still waits in it. A
    /// record that is not what was written ends the scan, because where the next one starts is unknown.
    /// That is the normal end of a segment whose process died in the middle of a write.
    ///
    /// @return the bytes after the last intact record
    static long recover(Path path, Visitor visitor) throws IOException {
        var size = Files.size(path);
        if (size < FORMAT.length) {
            // The process died before the segment held anything.
            Files.delete(path);
            return 0;
        }
        var position = (long) FORMAT.length;
        var segment = new Segment(path, size);
        try (var in = new DataInputStream(new BufferedInputStream(new FileInputStream(path.toFile()), SCAN_BUFFER))) {
            var format = in.readNBytes(FORMAT.length);
            // After a power loss a file may have its length and not its content, which reads as zeros.
            var written = !Arrays.equals(format, new byte[FORMAT.length]);
            if (written && !Arrays.equals(format, FORMAT)) {
                throw new IOException(path + " was not written by this version of the exporter queue");
            }
            while (written && size - position >= SegmentRecord.HEADER_LENGTH) {
                var header = in.readNBytes(SegmentRecord.HEADER_LENGTH);
                var metadataLength = SegmentRecord.metadataLength(header);
                var available = size - position - SegmentRecord.HEADER_LENGTH;
                if (metadataLength < 0 || metadataLength > available) {
                    break;
                }
                var metadata = in.readNBytes(metadataLength);
                var record = SegmentRecord.decode(header, metadata);
                if (record == null || record.payloadLength() > available - metadataLength) {
                    break;
                }
                if (header[0] == SegmentRecord.WAITING) {
                    segment.waiting++;
                    visitor.waiting(segment, position, record, metadata);
                }
                in.skipNBytes(record.payloadLength());
                position += SegmentRecord.HEADER_LENGTH + metadataLength + record.payloadLength();
            }
        } catch (IOException | RuntimeException failure) {
            segment.closeFile();
            throw failure;
        }
        segment.seal();
        return size - position;
    }

    synchronized long size() {
        return end;
    }

    /// Appends records, all or none.
    ///
    /// @return where the first one starts
    synchronized long append(List<SegmentRecord.Unwritten> records) throws IOException {
        var start = end;
        try {
            file.seek(start);
            for (var record : records) {
                record.writeTo(file);
                end += record.length();
            }
        } catch (IOException failure) {
            end = start;
            try {
                // The next append overwrites what was written, but may be shorter.
                file.setLength(start);
            } catch (IOException truncation) {
                failure.addSuppressed(truncation);
            }
            throw failure;
        }
        waiting += records.size();
        return start;
    }

    /// Reads what an append that has returned wrote.
    byte[] read(long position, int length) throws IOException {
        if (closed) {
            throw new IOException(path + " is closed");
        }
        var kept = idleReader.getAndSet(null);
        var reader = kept == null ? new RandomAccessFile(path.toFile(), "r") : kept;
        try {
            var data = new byte[length];
            reader.seek(position);
            reader.readFully(data);
            return data;
        } catch (EOFException truncated) {
            throw new IOException(path + " is shorter than what was written to it", truncated);
        } finally {
            if (!idleReader.compareAndSet(null, reader)) {
                reader.close();
            } else if (closed) {
                closeIdleReader();
            }
        }
    }

    private void closeIdleReader() throws IOException {
        var idle = idleReader.getAndSet(null);
        if (idle != null) {
            idle.close();
        }
    }

    /// Records that the queue is finished with the payload whose record starts at `position`. A closed
    /// segment ignores it.
    ///
    /// @return whether that was the last payload and the segment is gone
    synchronized boolean finish(long position) throws IOException {
        if (closed) {
            return false;
        }
        waiting--;
        file.seek(position);
        file.write(SegmentRecord.FINISHED);
        return sealed && discardWhenFinished();
    }

    /// Ends the segment, so that finishing its last payload deletes it.
    ///
    /// @return whether no payload waits in it and the segment is gone
    synchronized boolean seal() throws IOException {
        sealed = true;
        return !closed && discardWhenFinished();
    }

    private boolean discardWhenFinished() throws IOException {
        if (waiting > 0) {
            return false;
        }
        discard();
        return true;
    }

    /// Whether nothing appended from now on can be made durable.
    synchronized boolean isUnforceable() {
        return unforceable;
    }

    /// Returns once the first `length` bytes are on the storage device. It does not hold up appends, and
    /// callers that arrive while one waits for the device are served together by the next wait.
    ///
    /// After a failure the system may report the next attempt as successful without having written the
    /// data, so there is none: what was not on the device by then fails for good.
    void forceThrough(long length) throws IOException {
        forcing.lock();
        try {
            long through;
            synchronized (this) {
                if (discarded || forced >= length) {
                    return;
                }
                if (unforceable) {
                    throw new IOException("the storage device failed to take what was written to " + path);
                }
                through = end;
            }
            try {
                file.getFD().sync();
            } catch (IOException failure) {
                synchronized (this) {
                    if (discarded) {
                        return;
                    }
                    unforceable = true;
                }
                throw failure;
            }
            synchronized (this) {
                forced = through;
            }
        } finally {
            forcing.unlock();
        }
    }

    /// Closes the file and leaves it for the next run. Nothing may be appended any more.
    ///
    /// @param force whether to put it on the storage device first, for the callers of [#forceThrough] that
    ///              come too late to do so
    void close(boolean force) throws IOException {
        forcing.lock();
        try {
            try {
                if (force) {
                    forceThrough(size());
                }
            } finally {
                closeFile();
            }
        } finally {
            forcing.unlock();
        }
    }

    private synchronized void closeFile() throws IOException {
        closed = true;
        try {
            closeIdleReader();
        } finally {
            file.close();
        }
    }

    private void discard() throws IOException {
        discarded = true;
        closeFile();
        Files.deleteIfExists(path);
    }

    @Override
    public String toString() {
        return path.toString();
    }
}
