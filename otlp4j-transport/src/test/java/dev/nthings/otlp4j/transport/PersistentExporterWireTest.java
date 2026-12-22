package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.PersistencePolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// An OTLP exporter whose queue is on disk, stopped during an outage and started again.
@Timeout(60)
@DisplayName("Persistent OTLP exporter")
class PersistentExporterWireTest {

    private static final Duration BUDGET = Duration.ofSeconds(10);

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @TempDir
    Path directory;

    private final AtomicBoolean up = new AtomicBoolean();
    private final List<String> received = new CopyOnWriteArrayList<>();

    private OtlpReceiver destination(OtlpProtocol protocol) {
        return cleanup.receiver(OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder().protocols(protocol).ephemeralPort().build())
                .route(TRACES, (context, payload) -> {
                    if (!up.get()) {
                        return CompletableFuture.completedFuture(DeliveryResult.retryable("outage", Consumers.PROV));
                    }
                    payload.data().spans().forEach(span ->
                            received.add(context.metadata().header("x-tenant").getFirst() + ":" + span.name()));
                    return DeliveryResult.acceptedStage(Consumers.PROV);
                })
                .build()
                .start());
    }

    private OtlpExporterConfig exporter(OtlpProtocol protocol, int port) {
        return OtlpExporterConfig.builder()
                .protocol(protocol)
                .endpoint("127.0.0.1", port)
                .retryPolicy(new RetryPolicy(1, RetryPolicy.defaults().backoff(), true))
                .forwardHeaders("x-tenant")
                .queue(new DeliveryQueuePolicy(16 * 1024 * 1024, 2, OverflowPolicy.FAIL,
                        BatchPolicy.defaults(), PersistencePolicy.in(directory)))
                .build();
    }

    private static Pipeline<TracesData> pipeline(OtlpExporterConfig exporter) {
        return cleanup.client(Pipeline.builder(TRACES).to(new OtlpExporterFactory(), exporter).build());
    }

    private static void submit(Pipeline<TracesData> pipeline, String tenant, String span) {
        var client = new ClientMetadata(Optional.empty(), Map.of("x-tenant", List.of(tenant)));
        var result = pipeline.submit(
                Fixtures.traceData(Fixtures.span(span, Span.Kind.SERVER)), ConsumeContext.of(client, Deadline.never()));
        assertThat(result.toCompletableFuture().join()).isInstanceOf(DeliveryResult.Accepted.class);
    }

    @ParameterizedTest
    @EnumSource(OtlpProtocol.class)
    @DisplayName("what was acknowledged before a restart during an outage arrives after it, for the right tenant")
    void aRestartDuringAnOutageLosesNothing(OtlpProtocol protocol) {
        var config = exporter(protocol, destination(protocol).port());
        var first = pipeline(config);
        first.start();
        submit(first, "acme", "a1");
        submit(first, "globex", "g1");
        submit(first, "acme", "a2");
        first.shutdown(BUDGET).toCompletableFuture().join();
        assertThat(received).isEmpty();

        up.set(true);
        var second = pipeline(config);
        second.start();

        assertThat(second.flush(BUDGET).toCompletableFuture().join().isSuccess()).isTrue();
        assertThat(received).containsExactlyInAnyOrder("acme:a1", "acme:a2", "globex:g1");
    }

    @Test
    @DisplayName("a second gateway on the same queue does not start, and leaves the first one working")
    void aSecondGatewayOnTheSameQueueDoesNotStart() {
        up.set(true);
        var config = exporter(OtlpProtocol.GRPC, destination(OtlpProtocol.GRPC).port());
        var first = pipeline(config);
        first.start();

        assertThatThrownBy(() -> pipeline(config).start()).hasStackTraceContaining("in use by another running exporter");

        submit(first, "acme", "still-works");
        assertThat(first.flush(BUDGET).toCompletableFuture().join().isSuccess()).isTrue();
        assertThat(received).containsExactly("acme:still-works");
    }
}
