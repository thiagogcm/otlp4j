package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;

/// Reads and writes the export requests of one signal.
///
/// The methods that read a request expect one that a [WireValidator] has checked or that was written here. So each
/// message that a field holds is there at most once, and of the fields of a oneof the last one counts.
interface RequestCodec<T extends SignalData> {

    Signal<T> signal();

    MessageType type();

    /// Decodes a request.
    ///
    /// @throws IllegalArgumentException when it is none, or one that no batch can express
    T decode(WireBytes request);

    WireBytes encode(T batch);

    /// The number of items, counted without decoding them.
    default long itemCount(WireBytes request) {
        return RequestScanner.itemCount(request, signal());
    }

    /// The attributes of the resource of each resource group, without decoding the telemetry below it.
    default List<Attributes> resourceAttributes(WireBytes request) {
        return RequestScanner.resourceAttributes(request, signal());
    }

    /// Whether one encoded request after another is the request with the resource groups of both. Protobuf
    /// defines that for a message made of repeated fields.
    default boolean concatenates() {
        return true;
    }
}
