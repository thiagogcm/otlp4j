package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.LOGS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.PROFILES;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.TransportFixtures;
import dev.nthings.otlp4j.transport.Compression;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/// An OTLP/HTTP exporter and receiver talking to each other over a real connection.
@Timeout(60)
@DisplayName("OTLP/HTTP transport")
class HttpTransportTest {

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("round-trips every signal losslessly")
    @Test
    void roundTripsEverySignal() {
        var traces = new AtomicReference<TracesData>();
        var metrics = new AtomicReference<MetricsData>();
        var logs = new AtomicReference<LogsData>();
        var profiles = new AtomicReference<ProfilesData>();
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF))
                .route(TRACES, Consumers.record(TRACES, traces))
                .route(METRICS, Consumers.record(METRICS, metrics))
                .route(LOGS, Consumers.record(LOGS, logs))
                .route(PROFILES, Consumers.record(PROFILES, profiles)));
        var exporter = exporterTo(receiver);

        var sentTraces = TransportFixtures.richTraceData();
        var sentMetrics = TransportFixtures.richMetricsData();
        var sentLogs = TransportFixtures.richLogsData();

        assertThat(exporter.export(TRACES, sentTraces).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(exporter.export(METRICS, sentMetrics).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(exporter.export(LOGS, sentLogs).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
        var sentProfiles = TransportFixtures.profilesData();
        assertThat(exporter.export(PROFILES, sentProfiles).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);

        assertThat(traces.get()).isEqualTo(sentTraces);
        assertThat(metrics.get()).isEqualTo(sentMetrics);
        assertThat(logs.get()).isEqualTo(sentLogs);
        assertThat(profiles.get()).isEqualTo(sentProfiles);
    }

    @DisplayName("propagates partial success")
    @Test
    void propagatesPartialSuccess() {
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF))
                .route(TRACES, Consumers.partial(1L, "one span rejected")));
        var result = exporterTo(receiver)
                .export(TRACES, Fixtures.traceData(Fixtures.span("kept", Span.Kind.INTERNAL), Fixtures.span("rejected", Span.Kind.INTERNAL)))
                .toCompletableFuture().join();

        assertThat(result).isInstanceOf(DeliveryResult.Partial.class);
        assertThat(((DeliveryResult.Partial) result).rejectedItems()).isEqualTo(1L);
    }

    @DisplayName("gzip compression round-trips")
    @Test
    void gzipRoundTrips() {
        var received = new AtomicReference<TracesData>();
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF))
                .route(TRACES, Consumers.record(TRACES, received)));
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .protocol(OtlpProtocol.HTTP_PROTOBUF)
                        .endpoint("localhost", receiver.port())
                        .compression(Compression.GZIP)
                        .timeout(Duration.ofSeconds(5))
                        .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), false))
                        .build())
                .build()
                .start();
        cleanup.client(exporter);
        var sent = TransportFixtures.richTraceData();

        assertThat(exporter.export(TRACES, sent).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(received.get()).isEqualTo(sent);
    }

    @DisplayName("configured headers reach the consumer alongside the telemetry")
    @Test
    void headersReachTheConsumer() {
        var headers = new AtomicReference<Map<String, List<String>>>();
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder().protocol(OtlpProtocol.HTTP_PROTOBUF))
                .route(TRACES, (context, payload) -> {
                    headers.set(context.metadata().headers());
                    return DeliveryResult.acceptedStage(Consumers.PROV);
                }));
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .protocol(OtlpProtocol.HTTP_PROTOBUF)
                        .endpoint("localhost", receiver.port())
                        .addHeader("authorization", "Bearer token")
                        .timeout(Duration.ofSeconds(5))
                        .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), false))
                        .build())
                .build()
                .start();
        cleanup.client(exporter);

        assertThat(exporter.export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(headers.get()).containsEntry("authorization", List.of("Bearer token"));
    }

    private OtlpReceiver startReceiver(OtlpReceiver.Builder builder) {
        var receiver = builder.build();
        cleanup.receiver(receiver);
        return receiver.start();
    }

    private OtlpExporter exporterTo(OtlpReceiver receiver) {
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .protocol(OtlpProtocol.HTTP_PROTOBUF)
                        .endpoint("localhost", receiver.port())
                        .timeout(Duration.ofSeconds(5))
                        .retryPolicy(new RetryPolicy(1, BackoffPolicy.defaults(), false))
                        .build())
                .build()
                .start();
        cleanup.client(exporter);
        return exporter;
    }

    /// A receiver builder over `config` bound to an ephemeral port.
    private static OtlpReceiver.Builder receiver(OtlpReceiverConfig.Builder config) {
        return OtlpReceiver.builder().config(config.ephemeralPort().build());
    }
}
