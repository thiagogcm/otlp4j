package dev.nthings.otlp4j.conformance;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.component.ComponentId;
import dev.nthings.otlp4j.core.component.ComponentKind;
import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.policy.PersistencePolicy;
import dev.nthings.otlp4j.core.policy.RetryPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Provenance;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import dev.nthings.otlp4j.transport.OtlpExporterConfig;
import dev.nthings.otlp4j.transport.OtlpExporterFactory;
import dev.nthings.otlp4j.transport.OtlpProtocol;
import dev.nthings.otlp4j.transport.OtlpReceiver;
import dev.nthings.otlp4j.transport.OtlpReceiverConfig;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// An OTLP exporter whose queue is on disk, stopped during an outage and started again.
@Timeout(60)
@DisplayName("Persistent OTLP exporter")
class PersistentExporterTest {

    private static final Duration BUDGET = Duration.ofSeconds(10);
    private static final Provenance BACKEND =
            new Provenance(ComponentId.parse("backend"), ComponentKind.EXPORTER, TRACES);

    @TempDir
    Path directory;

    private final AtomicBoolean up = new AtomicBoolean();
    private final List<String> received = new CopyOnWriteArrayList<>();

    @ParameterizedTest(name = "{0}")
    @EnumSource(OtlpProtocol.class)
    @DisplayName("what was acknowledged before a restart during an outage arrives after it, for the right tenant")
    void aRestartDuringAnOutageLosesNothing(OtlpProtocol protocol) throws InterruptedException {
        try (var backend = backend(protocol)) {
            try (var before = startedPipeline(protocol, backend.port())) {
                submit(before, "acme", "a1");
                submit(before, "globex", "g1");
                submit(before, "acme", "a2");
            }
            assertThat(received).isEmpty();

            up.set(true);
            try (var after = startedPipeline(protocol, backend.port())) {
                assertThat(after.flush(BUDGET).isSuccess()).isTrue();
            }
            assertThat(received).containsExactlyInAnyOrder("acme:a1", "acme:a2", "globex:g1");
        }
    }

    @Test
    @DisplayName("a second gateway on the same queue does not start, and leaves the first one working")
    void aSecondGatewayOnTheSameQueueDoesNotStart() throws InterruptedException {
        up.set(true);
        try (var backend = backend(OtlpProtocol.GRPC);
                var first = startedPipeline(OtlpProtocol.GRPC, backend.port());
                var second = pipeline(OtlpProtocol.GRPC, backend.port())) {
            assertThatThrownBy(second::start).hasStackTraceContaining("in use by another running exporter");

            submit(first, "acme", "still-works");
            assertThat(first.flush(BUDGET).isSuccess()).isTrue();
            assertThat(received).containsExactly("acme:still-works");
        }
    }

    private OtlpReceiver backend(OtlpProtocol protocol) {
        return OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder().protocol(protocol).ephemeralPort().build())
                .route(TRACES, (context, traces) -> {
                    if (!up.get()) {
                        return DeliveryResult.retryable("outage", BACKEND);
                    }
                    var tenant = context.metadata().header("x-tenant").getFirst();
                    traces.data().spans().forEach(span -> received.add(tenant + ":" + span.name()));
                    return DeliveryResult.accepted(BACKEND);
                })
                .build()
                .start();
    }

    private Pipeline<TracesData> startedPipeline(OtlpProtocol protocol, int port) {
        var pipeline = pipeline(protocol, port);
        pipeline.start();
        return pipeline;
    }

    private Pipeline<TracesData> pipeline(OtlpProtocol protocol, int port) {
        var config = OtlpExporterConfig.builder()
                .protocol(protocol)
                .endpoint("127.0.0.1", port)
                .retryPolicy(new RetryPolicy(1, RetryPolicy.defaults().backoff(), true))
                .forwardHeaders("x-tenant")
                .queue(new DeliveryQueuePolicy(16 * 1024 * 1024, 2, OverflowPolicy.FAIL,
                        BatchPolicy.defaults(), PersistencePolicy.in(directory)))
                .build();
        return Pipeline.builder(TRACES).to(new OtlpExporterFactory(), config).build();
    }

    private static void submit(Pipeline<TracesData> pipeline, String tenant, String span) throws InterruptedException {
        var client = new ClientMetadata(Map.of("x-tenant", List.of(tenant)));
        var result = pipeline.submit(
                Fixtures.traceData(Fixtures.span(span, Span.Kind.SERVER)), ConsumeContext.of(client, Deadline.never()));
        assertThat(result).isInstanceOf(DeliveryResult.Accepted.class);
    }
}
