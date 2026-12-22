package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(30)
class OwnedExporterLifecycleTest {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private static final TracesData EMPTY = new TracesData(List.of());
    private static final Executor THREADS = Thread::startVirtualThread;

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void flushCapturesOnlyPreviouslyDispatchedExports(boolean grpc) throws Exception {
        var firstEntered = new CompletableFuture<Void>();
        var secondEntered = new CompletableFuture<Void>();
        var first = new CompletableFuture<DeliveryResult>();
        var second = new CompletableFuture<DeliveryResult>();
        var calls = new AtomicInteger();
        var receiver = cleanup.receiver(receiver(grpc).route(TRACES, (context, payload) -> {
            if (calls.getAndIncrement() == 0) {
                firstEntered.complete(null);
                return first;
            }
            secondEntered.complete(null);
            return second;
        }).build().start());
        try (var exporter = OtlpExporter.builder().config(exporter(grpc).endpoint("localhost", receiver.port())
                .timeout(BUDGET).build()).build().start()) {
            try {
                var batch = Fixtures.traceData(Fixtures.span("direct", Span.Kind.INTERNAL));
                var firstExport = exporter.export(TRACES, batch).toCompletableFuture();
                firstEntered.get(3, TimeUnit.SECONDS);
                var flush = exporter.flush(BUDGET).toCompletableFuture();
                assertThat(flush).isNotDone();
                var secondExport = exporter.export(TRACES, EMPTY).toCompletableFuture();
                secondEntered.get(3, TimeUnit.SECONDS);
                first.complete(DeliveryResult.partial(1, "rejected directly", Consumers.PROV));
                assertThat(firstExport.get(3, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Partial.class);
                // Unbuffered outcomes belong to export(), not a second loss report from flush().
                assertThat(flush.get(3, TimeUnit.SECONDS).isSuccess()).isTrue();
                assertThat(secondExport).isNotDone();
            } finally {
                first.complete(DeliveryResult.accepted(Consumers.PROV));
                second.complete(DeliveryResult.accepted(Consumers.PROV));
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true, context", "false, context", "true, future", "false, future",
            "true, deadline", "false, deadline"})
    void cancellationReachesTheReceiverRequest(boolean grpc, String trigger) throws Exception {
        var entered = new CompletableFuture<Void>();
        var cancelled = new CompletableFuture<Void>();
        var response = new CompletableFuture<DeliveryResult>();
        var receiver = cleanup.receiver(receiver(grpc).route(TRACES, (requestContext, payload) -> {
            requestContext.onCancel(() -> cancelled.complete(null));
            entered.complete(null);
            return response;
        }).build().start());
        try (var exporter = OtlpExporter.builder().config(exporter(grpc).endpoint("localhost", receiver.port())
                .timeout(Duration.ofSeconds(20)).build()).build().start()) {
            try {
                var deadline = trigger.equals("deadline")
                        ? Deadline.after(Duration.ofSeconds(2), Clock.systemUTC()) : Deadline.never();
                // The caller need not also turn its deadline into a cancellation callback.
                var context = new CallerContext(deadline);
                var delivery = exporter.export(context, TRACES, EMPTY).toCompletableFuture();
                entered.get(3, TimeUnit.SECONDS);
                switch (trigger) {
                    case "context" -> context.cancelled.complete(null);
                    case "future" -> delivery.cancel(true);
                    case "deadline" -> { }
                    default -> throw new AssertionError(trigger);
                }
                if (trigger.equals("deadline")) {
                    // The caller's deadline elapsing is a retryable timeout, reported as a result.
                    assertThat(delivery.join()).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                        assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                        assertThat(rejected.reason()).isEqualTo(DeliveryReason.TIMEOUT);
                    });
                } else {
                    assertThatThrownBy(delivery::join).isInstanceOf(RuntimeException.class);
                }
                cancelled.get(3, TimeUnit.SECONDS);
            } finally {
                response.complete(DeliveryResult.accepted(Consumers.PROV));
            }
        }
    }

    /// Connects through a URL's port, not the builder's 4317/4318 seed. A portless URL cannot be
    /// tested end to end because its port would be 80 or 443, which a test cannot bind.
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void urlEndpointDecidesTheConnectedPort(boolean grpc) throws Exception {
        var received = new CompletableFuture<Void>();
        var receiver = cleanup.receiver(receiver(grpc).route(TRACES, (context, payload) -> {
            received.complete(null);
            return CompletableFuture.completedFuture(DeliveryResult.accepted(Consumers.PROV));
        }).build().start());
        try (var exporter = OtlpExporter.builder().config(exporter(grpc).endpoint("http://localhost:" + receiver.port())
                .timeout(BUDGET).build()).build().start()) {
            assertThat(exporter.export(TRACES, EMPTY).toCompletableFuture().get(5, TimeUnit.SECONDS))
                    .isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(received).isCompleted();
        }
    }

    @ParameterizedTest
    @CsvSource({"true, NONE", "false, NONE", "true, GZIP", "false, GZIP"})
    void aRequestOverTheByteCapIsRefusedBeforeItIsSent(boolean grpc, Compression compression) {
        var calls = new AtomicInteger();
        var receiver = cleanup.receiver(receiver(grpc).route(TRACES, (context, payload) -> {
            calls.incrementAndGet();
            return DeliveryResult.acceptedStage(Consumers.PROV);
        }).build().start());
        try (var exporter = OtlpExporter.builder().config(exporter(grpc).endpoint("localhost", receiver.port())
                .compression(compression).maxRequestBytes(256).timeout(BUDGET).build()).build().start()) {
            // Compresses to well under the cap, which bounds the request before compression too.
            var large = Fixtures.traceData(Fixtures.span("x".repeat(1024), Span.Kind.INTERNAL));

            assertThat(exporter.export(TRACES, large).toCompletableFuture().join())
                    .isInstanceOfSatisfying(DeliveryResult.Rejected.class, refused -> {
                        assertThat(refused.disposition()).isEqualTo(Disposition.PERMANENT);
                        assertThat(refused.message()).contains("maxRequestBytes");
                    });
            assertThat(calls).hasValue(0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shutdownDrainsTheLastExportAndStopsAdmission(boolean grpc) throws Exception {
        var entered = new CompletableFuture<Void>();
        var response = new CompletableFuture<DeliveryResult>();
        var receiver = cleanup.receiver(
                receiver(grpc).route(TRACES, Consumers.gated(() -> entered.complete(null), response))
                        .build().start());
        try (var exporter = OtlpExporter.builder().config(exporter(grpc).endpoint("localhost", receiver.port())
                .timeout(BUDGET).build()).build().start()) {
            try {
                var delivery = exporter.export(TRACES, EMPTY).toCompletableFuture();
                entered.get(3, TimeUnit.SECONDS);
                var shutdown = exporter.shutdown(BUDGET);
                assertThat(shutdown.toCompletableFuture()).isNotDone();
                assertThat(exporter.export(TRACES, EMPTY).toCompletableFuture().join())
                        .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected ->
                                assertThat(rejected.reason()).isEqualTo(DeliveryReason.SHUTDOWN));
                response.complete(DeliveryResult.accepted(Consumers.PROV));
                assertThat(delivery.get(3, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
                shutdown.toCompletableFuture().get(5, TimeUnit.SECONDS);
                exporter.shutdown(BUDGET).toCompletableFuture().get(5, TimeUnit.SECONDS);
            } finally {
                response.complete(DeliveryResult.accepted(Consumers.PROV));
            }
        }
    }

    /// A slow credential refresh, like the encoding of a large batch, belongs to one export. Each refresh
    /// here returns only once the other export has reached its own.
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void concurrentExportsPrepareTheirRequestsInParallel(boolean grpc) throws Exception {
        var refreshing = new CyclicBarrier(2);
        var receiver = cleanup.receiver(receiver(grpc).route(TRACES, (context, payload) ->
                CompletableFuture.completedFuture(DeliveryResult.accepted(Consumers.PROV))).build().start());
        try (var exporter = OtlpExporter.builder().config(exporter(grpc).endpoint("localhost", receiver.port())
                .headers(() -> {
                    try {
                        refreshing.await(3, TimeUnit.SECONDS);
                    } catch (Exception alone) {
                        throw new IllegalStateException("no other export prepared its request", alone);
                    }
                    return Map.of();
                }).build()).build().start()) {
            var first = CompletableFuture.supplyAsync(() -> exporter.export(TRACES, EMPTY), THREADS)
                    .thenCompose(Function.identity());
            var second = CompletableFuture.supplyAsync(() -> exporter.export(TRACES, EMPTY), THREADS)
                    .thenCompose(Function.identity());
            assertThat(first.get(10, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(second.get(10, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shutdownDrainsAnExportStillPreparingItsRequest(boolean grpc) throws Exception {
        var preparing = new CompletableFuture<Void>();
        var credential = new CompletableFuture<Map<String, String>>().orTimeout(5, TimeUnit.SECONDS);
        var receiver = cleanup.receiver(receiver(grpc).route(TRACES, (context, payload) ->
                CompletableFuture.completedFuture(DeliveryResult.accepted(Consumers.PROV))).build().start());
        try (var exporter = OtlpExporter.builder().config(exporter(grpc).endpoint("localhost", receiver.port())
                .headers(() -> {
                    preparing.complete(null);
                    return credential.join();
                }).build()).build().start()) {
            var delivery = CompletableFuture.supplyAsync(() -> exporter.export(TRACES, EMPTY), THREADS)
                    .thenCompose(Function.identity());
            preparing.get(3, TimeUnit.SECONDS);
            var shutdown = exporter.shutdown(BUDGET).toCompletableFuture();
            assertThat(shutdown).isNotDone();
            credential.complete(Map.of());
            assertThat(delivery.get(3, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
            shutdown.get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void timedOutShutdownRemainsObservableFromClose(boolean grpc) throws Exception {
        var entered = new CompletableFuture<Void>();
        var response = new CompletableFuture<DeliveryResult>();
        var receiver = cleanup.receiver(
                receiver(grpc).route(TRACES, Consumers.gated(() -> entered.complete(null), response))
                        .build().start());
        var exporter = OtlpExporter.builder().config(exporter(grpc).endpoint("localhost", receiver.port())
                .timeout(Duration.ofSeconds(20)).build()).build().start();
        try {
            exporter.export(TRACES, EMPTY);
            entered.get(3, TimeUnit.SECONDS);
            var shutdown = exporter.shutdown(Duration.ofMillis(50));
            assertThatThrownBy(() -> shutdown.toCompletableFuture().get(2, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class);
            response.complete(DeliveryResult.accepted(Consumers.PROV));
            assertThatThrownBy(() -> exporter.shutdown(BUDGET).toCompletableFuture().get(2, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class);
            assertThatThrownBy(exporter::close).isInstanceOf(RuntimeException.class);
        } finally {
            response.complete(DeliveryResult.accepted(Consumers.PROV));
            try {
                exporter.close();
            } catch (RuntimeException expected) {
                // The memoized timeout has already been asserted; continue fixture cleanup.
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void expiredDeadlineIsRejectedBeforeRequestPreparation(boolean grpc) {
        var preparations = new AtomicInteger();
        var config = OtlpExporterConfig.builder()
                .protocol(grpc ? OtlpProtocol.GRPC : OtlpProtocol.HTTP_PROTOBUF).headers(() -> {
            preparations.incrementAndGet();
            return Map.of();
        }).build();
        // A custom context can expose its deadline independently of its cancellation flag.
        var context = new CallerContext(new Deadline(Instant.EPOCH));
        try (var exporter = OtlpExporter.builder().config(config).build().start()) {
            assertThatThrownBy(() -> exporter.export(context, TRACES, EMPTY).toCompletableFuture().join())
                    .isInstanceOf(RuntimeException.class);
            assertThat(preparations.get()).isZero();
        }
    }

    private static OtlpProtocol protocol(boolean grpc) {
        return grpc ? OtlpProtocol.GRPC : OtlpProtocol.HTTP_PROTOBUF;
    }

    private static OtlpReceiver.Builder receiver(boolean grpc) {
        return OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder().protocols(protocol(grpc)).ephemeralPort().build());
    }

    private static OtlpExporterConfig.Builder exporter(boolean grpc) {
        return OtlpExporterConfig.builder().protocol(protocol(grpc));
    }

    private static final class CallerContext implements ConsumeContext {
        private final Deadline deadline;
        private final CompletableFuture<Void> cancelled = new CompletableFuture<>();

        private CallerContext(Deadline deadline) { this.deadline = deadline; }
        @Override public ClientMetadata metadata() { return ClientMetadata.empty(); }
        @Override public Deadline deadline() { return deadline; }
        @Override public boolean isCancelled() { return cancelled.isDone(); }
        @Override public void onCancel(Runnable callback) { cancelled.thenRun(callback); }
    }
}
