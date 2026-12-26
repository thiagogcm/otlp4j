package dev.nthings.otlp4j.bench;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.nthings.otlp4j.codec.ExportRequests;
import dev.nthings.otlp4j.codec.WireBytes;
import dev.nthings.otlp4j.codec.WireEncoding;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.core.signal.Signal;
import dev.nthings.otlp4j.model.SignalData;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/// The cost of decoding a request and encoding it again, from bytes to bytes and without a socket.
@State(Scope.Benchmark)
@BenchmarkMode({Mode.Throughput, Mode.AverageTime})
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class CodecMarshallingBenchmark {

    @Param({"TRACES", "METRICS", "LOGS"})
    public String signal;

    @Param({"small", "large"})
    public String size;

    private Signal<?> descriptor;
    private byte[] request;

    /// Encodes the request that every invocation starts from.
    @Setup(Level.Trial)
    public void setUp() {
        var items = BenchmarkPayloads.itemCount(size);
        var payload = switch (signal) {
            case "TRACES" -> Payload.of(BenchmarkPayloads.traces(items));
            case "METRICS" -> Payload.of(BenchmarkPayloads.metrics(items));
            case "LOGS" -> Payload.of(BenchmarkPayloads.logs(items));
            default -> throw new IllegalArgumentException("unknown signal: " + signal);
        };
        descriptor = payload.signal();
        request = ExportRequests.bytes(payload).toByteArray();
    }

    /// A gateway whose component changed the batch: the request is mapped to it and back.
    @Benchmark
    public WireBytes parseDecodeEncodeSerialize() throws InvalidProtocolBufferException {
        return roundTrip(descriptor);
    }

    private <T extends SignalData> WireBytes roundTrip(Signal<T> signal) throws InvalidProtocolBufferException {
        var received = ExportRequests.decode(signal, request, WireEncoding.PROTOBUF);
        return ExportRequests.bytes(Payload.of(received.data()));
    }

    /// A gateway that forwards what it received.
    @Benchmark
    public WireBytes parseSerialize() throws InvalidProtocolBufferException {
        return ExportRequests.bytes(ExportRequests.decode(descriptor, request, WireEncoding.PROTOBUF));
    }
}
