package dev.nthings.otlp4j.bench;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;

import dev.nthings.otlp4j.core.component.ComponentContext;
import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.CreateContext;
import dev.nthings.otlp4j.core.component.Exporter;
import dev.nthings.otlp4j.core.component.ExporterFactory;
import dev.nthings.otlp4j.core.component.TimeBudget;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.pipeline.PipelineId;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Gateway;
import dev.nthings.otlp4j.service.GatewayRuntime;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpExporterFactory;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import dev.nthings.otlp4j.transport.OtlpReceiverFactory;
import java.time.Duration;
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

    private static final ComponentId RECV = ComponentId.parse("in");
    private static final ComponentId SINK = ComponentId.parse("out");
    private static final ComponentId CLIENT = ComponentId.parse("client");

    @Param({"GRPC", "HTTP"})
    public String protocol;

    @Param({"small", "large"})
    public String size;

    private ComponentContext base;
    private ConsumeContext context;
    private GatewayRuntime backend;
    private GatewayRuntime gateway;
    private Exporter<TracesData> client;
    private Payload<TracesData> payload;

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        base = ComponentContext.defaults();
        context = ConsumeContext.of(ClientMetadata.empty(), Deadline.after(Duration.ofSeconds(30), base.clock()));
        payload = Payload.of(TRACES, BenchmarkPayloads.traces(BenchmarkPayloads.itemCount(size)));

        backend = buildBackend(protocol);
        backend.start();
        var backendPort = boundPort(backend);

        gateway = buildGateway(protocol, backendPort);
        gateway.start();
        var gatewayPort = boundPort(gateway);

        client = buildClient(protocol, gatewayPort);
        client.start();
    }

    @Benchmark
    public DeliveryResult receiveForwardExport() {
        return client.consume(context, payload).toCompletableFuture().join();
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        if (client != null) {
            client.shutdown(TimeBudget.of(Duration.ofSeconds(5)));
        }
        if (gateway != null) {
            gateway.close();
        }
        if (backend != null) {
            backend.close();
        }
    }

    private static GatewayRuntime buildBackend(String protocol) {
        var gw = Gateway.builder();
        var in = gw.receiver(RECV, new OtlpReceiverFactory(), ephemeralReceiver(protocol));
        var out = gw.exporter(SINK,
                ExporterFactory.of("accept", (ctx, data, provenance) -> DeliveryResult.acceptedStage(provenance)));
        gw.pipeline(PipelineId.of(TRACES), p -> p.from(in).to(out));
        return gw.build();
    }

    private static GatewayRuntime buildGateway(String protocol, int backendPort) {
        var gw = Gateway.builder();
        var in = gw.receiver(RECV, new OtlpReceiverFactory(), ephemeralReceiver(protocol));
        var out = gw.exporter(SINK, new OtlpExporterFactory(), exporterConfig(protocol, backendPort));
        gw.pipeline(PipelineId.of(TRACES), p -> p.from(in).to(out));
        return gw.build();
    }

    private Exporter<TracesData> buildClient(String protocol, int gatewayPort) {
        var ctx = new CreateContext(CLIENT, base);
        return new OtlpExporterFactory().create(ctx, exporterConfig(protocol, gatewayPort), TRACES);
    }

    private static OtlpProtocol otlp(String protocol) {
        return switch (protocol) {
            case "GRPC" -> OtlpProtocol.GRPC;
            case "HTTP" -> OtlpProtocol.HTTP;
            default -> throw new IllegalArgumentException("unknown protocol: " + protocol);
        };
    }

    /// Without a queue, each hop answers only after the next one has.
    private static OtlpExporterConfig exporterConfig(String protocol, int port) {
        return OtlpExporterConfig.builder()
                .protocol(otlp(protocol))
                .port(port)
                .noQueue()
                .build();
    }

    private static OtlpReceiverConfig ephemeralReceiver(String protocol) {
        return OtlpReceiverConfig.builder().protocol(otlp(protocol)).ephemeralPort().build();
    }

    private static int boundPort(GatewayRuntime runtime) {
        return runtime.boundPort(RECV).orElseThrow(() -> new IllegalStateException("receiver has no bound port"));
    }
}
