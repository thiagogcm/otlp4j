package dev.nthings.otlp4j.codec;

import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.Map;

/// The codec of each signal.
final class RequestCodecs {

    private static final Map<Signal<?>, RequestCodec<?>> ALL = Map.of(
            Signal.TRACES, new TracesCodec(),
            Signal.METRICS, new MetricsCodec(),
            Signal.LOGS, new LogsCodec(),
            Signal.PROFILES, new ProfilesCodec());

    private RequestCodecs() {}

    @SuppressWarnings("unchecked") // The signal decides what its batches are.
    static <T extends SignalData> RequestCodec<T> of(Signal<T> signal) {
        return (RequestCodec<T>) ALL.get(signal);
    }
}
