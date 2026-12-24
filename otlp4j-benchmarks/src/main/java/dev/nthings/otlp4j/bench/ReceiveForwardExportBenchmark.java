package dev.nthings.otlp4j.bench;

import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.transport.OtlpClient;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/// Sends a batch from a client through a gateway to a backend, over two real OTLP hops, and waits for the backend's
/// answer.
@State(Scope.Benchmark)
@BenchmarkMode({Mode.Throughput, Mode.AverageTime})
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class ReceiveForwardExportBenchmark {

    @Param({"GRPC", "HTTP"})
    public String protocol;

    @Param({"small", "large"})
    public String size;

    private Gateway backend;
    private Gateway gateway;
    private OtlpClient client;
    private Payload<TracesData> payload;

    @Setup(Level.Trial)
    public void setUp() {
        payload = Payload.of(BenchmarkPayloads.traces(BenchmarkPayloads.itemCount(size)));

        var backendBuilder = Gateway.builder();
        var backendIn = backendBuilder.receiver(receiver());
        backendBuilder.traces().from(backendIn)
                // A function of the batch would have it decoded, which no other step here does.
                .to(ExporterFactory.ofConsumer("accept", (_, _) -> DeliveryResult.accepted()));
        backend = backendBuilder.start();

        var gatewayBuilder = Gateway.builder();
        var gatewayIn = gatewayBuilder.receiver(receiver());
        gatewayBuilder.traces().from(gatewayIn).to(exporter(backend.port(backendIn)));
        gateway = gatewayBuilder.start();

        client = exporter(gateway.port(gatewayIn)).open();
    }

    @Benchmark
    public DeliveryResult receiveForwardExport() throws InterruptedException {
        return client.export(ConsumeContext.defaults(), payload);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        client.close();
        gateway.close();
        backend.close();
    }

    private OtlpReceiver receiver() {
        return OtlpReceiver.of(OtlpProtocol.valueOf(protocol)).withAnyPort();
    }

    /// Without a queue, each hop answers only after the next one has.
    private OtlpExporter exporter(int port) {
        return OtlpExporter.of(OtlpProtocol.valueOf(protocol)).withEndpoint("http://localhost:" + port).withoutQueue();
    }
}
