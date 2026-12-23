package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.LOGS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.METRICS;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.PROFILES;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.policy.BackoffPolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.testing.TransportFixtures;
import dev.nthings.otlp4j.transport.Compression;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyChannelBuilder;
import io.opentelemetry.proto.collector.profiles.v1development.ProfilesServiceGrpc;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

/// An OTLP/gRPC exporter and receiver talking to each other over a real connection.
@Timeout(60)
@DisplayName("OTLP/gRPC transport")
class GrpcTransportTest {

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @DisplayName("round-trips every signal losslessly")
    @Test
    void roundTripsEverySignal() {
        var traces = new AtomicReference<TracesData>();
        var metrics = new AtomicReference<MetricsData>();
        var logs = new AtomicReference<LogsData>();
        var profiles = new AtomicReference<ProfilesData>();
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder())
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

    @DisplayName("a dangling dictionary reference is the sender's error")
    @Test
    void danglingReferenceYieldsInvalidArgument() {
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder())
                .route(PROFILES, Consumers.record(PROFILES, new AtomicReference<>())));
        var channel = NettyChannelBuilder.forAddress("localhost", receiver.port()).usePlaintext().build();
        cleanup.client(channel::shutdownNow);
        var stub = ProfilesServiceGrpc.newBlockingStub(channel);

        assertThatThrownBy(() -> stub.export(HttpReceiverWireTest.danglingProfilesRequest()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, failure ->
                        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @DisplayName("a consumer that throws an Error gives its admission permit back")
    @Test
    void aFatalConsumerErrorReleasesItsAdmissionPermit() {
        var throwing = new AtomicBoolean(true);
        var consumer = new SignalConsumer<TracesData>() {
            @Override
            public CompletionStage<DeliveryResult> consume(ConsumeContext context, Payload<TracesData> data) {
                if (throwing.getAndSet(false)) {
                    throw new StackOverflowError("simulated");
                }
                return DeliveryResult.acceptedStage(new Provenance(
                        ComponentId.parse("test"), ComponentKind.EXPORTER, TRACES));
            }
        };
        var receiver = startReceiver(
                receiver(OtlpReceiverConfig.builder().maxInFlightRequests(1)).route(TRACES, consumer));
        var exporter = exporterTo(receiver);
        var traces = Fixtures.traceData(Fixtures.span("op", Span.Kind.SERVER));

        // The Error escapes the dispatcher, so the receiver answers with a non-retryable gRPC status
        // the exporter reports as a permanent rejection.
        assertThat(exporter.export(TRACES, traces).toCompletableFuture().join())
                .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected ->
                        assertThat(rejected.disposition()).isEqualTo(Disposition.PERMANENT));

        assertThat(exporter.export(TRACES, traces).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
    }

    @DisplayName("propagates partial success")
    @Test
    void propagatesPartialSuccess() {
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder())
                .route(TRACES, Consumers.partial(1L, "one span rejected")));
        var result = exporterTo(receiver)
                .export(TRACES, Fixtures.traceData(
                        Fixtures.span("kept", Span.Kind.INTERNAL), Fixtures.span("rejected", Span.Kind.INTERNAL)))
                .toCompletableFuture().join();

        assertThat(result).isInstanceOf(DeliveryResult.Partial.class);
        assertThat(((DeliveryResult.Partial) result).rejectedItems()).isEqualTo(1L);
    }

    @DisplayName("bounds a client-requested deadline to the configured cap and honours a shorter one")
    @Test
    void boundsClientRequestedDeadline() {
        var seen = new AtomicReference<Deadline>();
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder().maxClientTimeout(Duration.ofSeconds(5)))
                .route(TRACES, (context, payload) -> {
                    seen.set(context.deadline());
                    return CompletableFuture.completedFuture(DeliveryResult.accepted(Consumers.PROV));
                }));
        var clock = Clock.systemUTC();

        assertThat(exporterTo(receiver, Duration.ofHours(1))
                        .export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(seen.get().remaining(clock)).isPositive().isLessThanOrEqualTo(Duration.ofSeconds(5));

        assertThat(exporterTo(receiver, Duration.ofSeconds(2))
                        .export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOf(DeliveryResult.Accepted.class);
        assertThat(seen.get().remaining(clock)).isPositive().isLessThanOrEqualTo(Duration.ofSeconds(2));
    }

    @DisplayName("gzip compression round-trips")
    @Test
    void gzipRoundTrips() {
        var received = new AtomicReference<TracesData>();
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder())
                .route(TRACES, Consumers.record(TRACES, received)));
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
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

    @DisplayName("an unrouted signal surfaces as retryable UNAVAILABLE")
    @Test
    void unroutedSignalSurfacesAsUnavailable() {
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder()));
        var exporter = exporterTo(receiver);

        assertThat(exporter.export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                    assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                    assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
                    assertThat(rejected.message()).contains("UNAVAILABLE");
                });
    }

    @DisplayName("configured headers reach the consumer alongside the telemetry")
    @Test
    void headersReachTheConsumer() {
        var headers = new AtomicReference<Map<String, List<String>>>();
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder())
                .route(TRACES, (context, payload) -> {
                    headers.set(context.metadata().headers());
                    return DeliveryResult.acceptedStage(Consumers.PROV);
                }));
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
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

    @DisplayName("a retryable rejection with a cause surfaces as retryable")
    @Test
    void rejectionWithCause() {
        var receiver = startReceiver(receiver(OtlpReceiverConfig.builder())
                .route(TRACES, Consumers.retryableWithCause("downstream flaked", new IllegalStateException("boom"))));

        assertThat(exporterTo(receiver).export(TRACES, TransportFixtures.richTraceData()).toCompletableFuture().join())
                .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                    assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                    assertThat(rejected.reason()).isEqualTo(DeliveryReason.DOWNSTREAM);
                });
    }

    private OtlpReceiver startReceiver(OtlpReceiver.Builder builder) {
        var receiver = builder.build();
        cleanup.receiver(receiver);
        return receiver.start();
    }

    private OtlpExporter exporterTo(OtlpReceiver receiver) {
        return exporterTo(receiver, Duration.ofSeconds(5));
    }

    private OtlpExporter exporterTo(OtlpReceiver receiver, Duration timeout) {
        var exporter = OtlpExporter.builder()
                .config(OtlpExporterConfig.builder()
                        .endpoint("localhost", receiver.port())
                        .timeout(timeout)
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
