package dev.nthings.otlp4j.conformance;

import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.RecordingGatewayMetrics;
import dev.nthings.otlp4j.testing.conformance.Protocol;
import dev.nthings.otlp4j.testing.policy.ExportObservation;
import dev.nthings.otlp4j.testing.policy.ExportProgram;
import dev.nthings.otlp4j.testing.policy.PolicyExporterUnderTest;
import dev.nthings.otlp4j.testing.policy.ProgrammedOtlpServer;
import dev.nthings.otlp4j.transport.OtlpExporter;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

/// Drives the bundled transport over one protocol: one export of a fixed batch to a [ProgrammedOtlpServer],
/// under the policies of the program.
final class Otlp4jPolicyExporterUnderTest implements PolicyExporterUnderTest {

    /// How long a retry scheduled after the total deadline may take to end before the arrivals are read.
    private static final Duration TEARDOWN_GRACE = Duration.ofSeconds(1);

    private static final String RETRIES_COUNTER = "otlp4j.exporter.export.retries";

    private final Protocol protocol;

    Otlp4jPolicyExporterUnderTest(Protocol protocol) {
        this.protocol = protocol;
    }

    @Override
    public ExportObservation runOnce(ExportProgram program) {
        var server = ProgrammedOtlpServer.start(protocol, program.script());
        try {
            var telemetry = new RecordingGatewayMetrics();
            var exporter = buildExporter(server.port(), program, telemetry);
            DeliveryResult result = null;
            Throwable failure = null;
            long start = System.nanoTime();
            try {
                result = exporter.export(SignalDescriptor.TRACES, batch()).toCompletableFuture().join();
            } catch (CompletionException | CancellationException e) {
                failure = e;
            }
            long elapsedNanos = System.nanoTime() - start;
            // Before the arrivals are read, so that no retry can still add one.
            try {
                exporter.shutdown(TEARDOWN_GRACE);
            } catch (InterruptedException | TimeoutException ignored) {
                // The transport was interrupted, so no retry follows either.
            }
            return ExportObservation.of(
                    server.attempts(),
                    server.interAttemptGaps(),
                    Duration.ofNanos(elapsedNanos),
                    result,
                    failure,
                    (int) telemetry.counterValue(RETRIES_COUNTER));
        } finally {
            server.close();
        }
    }

    /// Builds a real exporter pointed at the programmed server, configured with the program's policies
    /// through the public config surface: the per-attempt timeout maps to the client timeout and the
    /// total timeout to the configured total budget.
    /// The exporter reports to `telemetry`, so the real wire client's per-attempt retry counting is
    /// observable through the exporter's `otlp4j.exporter.export.retries` instrument.
    private OtlpExporter buildExporter(int port, ExportProgram program, RecordingGatewayMetrics telemetry) {
        var config = OtlpExporterConfig.builder()
                .protocol(protocol == Protocol.GRPC ? OtlpProtocol.GRPC : OtlpProtocol.HTTP)
                .host("127.0.0.1")
                .port(port)
                .timeout(program.timeout().perAttempt())
                .totalTimeout(program.timeout().total())
                .retryPolicy(program.retry())
                .build();
        return OtlpExporter.builder().config(config).telemetry(telemetry).build().start();
    }

    private static TracesData batch() {
        return Fixtures.traceData(Fixtures.span("policy-probe", Span.Kind.SERVER));
    }

    @Override
    public Protocol protocol() {
        return protocol;
    }

    @Override
    public void close() {
        // No shared fixture: each runOnce owns and closes its server and exporter.
    }
}
