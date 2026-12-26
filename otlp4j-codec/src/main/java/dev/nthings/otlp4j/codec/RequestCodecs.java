package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.List;

/// The codec of each signal.
final class RequestCodecs {

    private static final List<RequestCodec<?>> ALL =
            List.of(new TracesCodec(), new MetricsCodec(), new LogsCodec(), new ProfilesCodec());

    private RequestCodecs() {}

    @SuppressWarnings("unchecked") // The signal decides what its batches are.
    static <T extends SignalData> RequestCodec<T> of(Signal<T> signal) {
        for (var codec : ALL) {
            if (codec.signal() == signal) {
                return (RequestCodec<T>) codec;
            }
        }
        throw new IllegalArgumentException("no codec for " + signal);
    }
}
