package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.Signal.TRACES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.nthings.otlp4j.core.consumer.ClientMetadata;
import dev.nthings.otlp4j.core.consumer.ConsumeContext;
import dev.nthings.otlp4j.core.consumer.Deadline;
import dev.nthings.otlp4j.core.consumer.SignalConsumer;
import dev.nthings.otlp4j.core.consumer.SignalConsumers;
import dev.nthings.otlp4j.core.result.DeliveryReason;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.result.Disposition;
import dev.nthings.otlp4j.core.signal.Payload;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

@Timeout(30)
/// How a client treats exports in flight when they are cancelled, or when it is flushed or shut down.
class OtlpClientTest {
    private static final Duration BUDGET = Duration.ofSeconds(5);
    private static final TracesData EMPTY = new TracesData(List.of());

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    @ParameterizedTest
    @EnumSource
    void flushCapturesOnlyPreviouslyDispatchedExports(OtlpProtocol protocol) throws Exception {
        var firstEntered = new CompletableFuture<Void>();
        var secondEntered = new CompletableFuture<Void>();
        var first = new CompletableFuture<DeliveryResult>();
        var second = new CompletableFuture<DeliveryResult>();
        var calls = new AtomicInteger();
        var server = server(protocol, (context, payload) -> {
            if (calls.getAndIncrement() == 0) {
                firstEntered.complete(null);
                return Consumers.await(first);
            }
            secondEntered.complete(null);
            return Consumers.await(second);
        });
        try (var client = exporter(protocol, server).open()) {
            try {
                var batch = Fixtures.traceData(Fixtures.span("direct", Span.Kind.INTERNAL));
                var firstExport = Background.call(() -> client.export(batch));
                firstEntered.get(3, TimeUnit.SECONDS);
                var flush = Background.runUntilItWaits(() -> client.flush(BUDGET));
                var secondExport = Background.call(() -> client.export(EMPTY));
                secondEntered.get(3, TimeUnit.SECONDS);
                first.complete(DeliveryResult.partial(1, "rejected directly"));
                assertThat(firstExport.get(3, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Partial.class);
                flush.get(3, TimeUnit.SECONDS);
                assertThat(secondExport).isNotDone();
            } finally {
                first.complete(DeliveryResult.accepted());
                second.complete(DeliveryResult.accepted());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"GRPC, interrupt", "HTTP, interrupt", "GRPC, deadline", "HTTP, deadline"})
    void cancellationReachesTheReceiverRequest(OtlpProtocol protocol, String trigger) throws Exception {
        var entered = new CompletableFuture<Void>();
        var cancelled = new CompletableFuture<Void>();
        var response = new CompletableFuture<DeliveryResult>();
        var server = server(protocol, (requestContext, payload) -> {
            entered.complete(null);
            try {
                return Consumers.await(response);
            } catch (InterruptedException interrupted) {
                cancelled.complete(null);
                throw interrupted;
            }
        });
        try (var client = exporter(protocol, server).withTimeout(Duration.ofSeconds(20)).open()) {
            try {
                var deadline = trigger.equals("deadline")
                        ? Deadline.after(Duration.ofSeconds(2), Clock.systemUTC()) : Deadline.never();
                var context = ConsumeContext.of(ClientMetadata.empty(), deadline);
                var delivery = Background.call(() -> client.export(context, Payload.of(EMPTY)));
                entered.get(3, TimeUnit.SECONDS);
                switch (trigger) {
                    case "interrupt" -> delivery.cancel(true);
                    case "deadline" -> { }
                    default -> throw new AssertionError(trigger);
                }
                if (trigger.equals("deadline")) {
                    // The caller's deadline elapsing is a retryable timeout, reported as a result.
                    assertThat(delivery.get(5, TimeUnit.SECONDS)).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                        assertThat(rejected.disposition()).isEqualTo(Disposition.RETRYABLE);
                        assertThat(rejected.reason()).isEqualTo(DeliveryReason.TIMEOUT);
                    });
                } else {
                    assertThatThrownBy(delivery::get).isInstanceOf(CancellationException.class);
                }
                cancelled.get(3, TimeUnit.SECONDS);
            } finally {
                response.complete(DeliveryResult.accepted());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"GRPC, NONE", "HTTP, NONE", "GRPC, GZIP", "HTTP, GZIP"})
    void aRequestOverTheByteCapIsRefusedBeforeItIsSent(OtlpProtocol protocol, Compression compression) throws InterruptedException {
        var calls = new AtomicInteger();
        var server = server(protocol, (context, payload) -> {
            calls.incrementAndGet();
            return DeliveryResult.accepted();
        });
        try (var client = exporter(protocol, server).withCompression(compression).withMaxRequestBytes(256).open()) {
            // Compresses to well under the cap, which bounds the request before compression too.
            var large = Fixtures.traceData(Fixtures.span("x".repeat(1024), Span.Kind.INTERNAL));

            assertThat(client.export(large))
                    .isInstanceOfSatisfying(DeliveryResult.Rejected.class, refused -> {
                        assertThat(refused.disposition()).isEqualTo(Disposition.PERMANENT);
                        assertThat(refused.message()).contains("maxRequestBytes");
                    });
            assertThat(calls).hasValue(0);
        }
    }

    @ParameterizedTest
    @EnumSource
    void shutdownDrainsTheLastExportAndStopsAdmission(OtlpProtocol protocol) throws Exception {
        var entered = new CompletableFuture<Void>();
        var response = new CompletableFuture<DeliveryResult>();
        var server = server(protocol, Consumers.gated(() -> entered.complete(null), response));
        try (var client = exporter(protocol, server).open()) {
            try {
                var delivery = Background.call(() -> client.export(EMPTY));
                entered.get(3, TimeUnit.SECONDS);
                var shutdown = Background.runUntilItWaits(() -> client.shutdown(BUDGET));
                assertThat(client.export(EMPTY))
                        .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected ->
                                assertThat(rejected.reason()).isEqualTo(DeliveryReason.SHUTDOWN));
                response.complete(DeliveryResult.accepted());
                assertThat(delivery.get(3, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
                shutdown.get(5, TimeUnit.SECONDS);
            } finally {
                response.complete(DeliveryResult.accepted());
            }
        }
    }

    /// A slow credential refresh, like the encoding of a large batch, belongs to one export. Each refresh
    /// here returns only once the other export has reached its own.
    @ParameterizedTest
    @EnumSource
    void concurrentExportsPrepareTheirRequestsInParallel(OtlpProtocol protocol) throws Exception {
        var refreshing = new CyclicBarrier(2);
        var server = server(protocol, Consumers.accepting());
        try (var client = exporter(protocol, server)
                .withHeaders(() -> {
                    try {
                        refreshing.await(3, TimeUnit.SECONDS);
                    } catch (Exception alone) {
                        throw new IllegalStateException("no other export prepared its request", alone);
                    }
                    return Map.of();
                }).open()) {
            var first = Background.call(() -> client.export(EMPTY));
            var second = Background.call(() -> client.export(EMPTY));
            assertThat(first.get(10, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
            assertThat(second.get(10, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
        }
    }

    @ParameterizedTest
    @EnumSource
    void shutdownDrainsAnExportStillPreparingItsRequest(OtlpProtocol protocol) throws Exception {
        var preparing = new CompletableFuture<Void>();
        var credential = new CompletableFuture<Map<String, String>>().orTimeout(5, TimeUnit.SECONDS);
        var server = server(protocol, Consumers.accepting());
        try (var client = exporter(protocol, server)
                .withHeaders(() -> {
                    preparing.complete(null);
                    return credential.join();
                }).open()) {
            var delivery = Background.call(() -> client.export(EMPTY));
            preparing.get(3, TimeUnit.SECONDS);
            var shutdown = Background.runUntilItWaits(() -> client.shutdown(BUDGET));
            credential.complete(Map.of());
            assertThat(delivery.get(3, TimeUnit.SECONDS)).isInstanceOf(DeliveryResult.Accepted.class);
            shutdown.get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @EnumSource
    void shutdownThatRunsOutOfTimeEndsTheExportRetryably(OtlpProtocol protocol) throws Exception {
        var entered = new CompletableFuture<Void>();
        var response = new CompletableFuture<DeliveryResult>();
        var server = server(protocol, Consumers.gated(() -> entered.complete(null), response));
        try (var client = exporter(protocol, server).withTimeout(Duration.ofSeconds(20)).open()) {
            var delivery = Background.call(() -> client.export(EMPTY));
            entered.get(3, TimeUnit.SECONDS);
            assertThatThrownBy(() -> client.shutdown(Duration.ofMillis(50))).isInstanceOf(TimeoutException.class);
            assertThat(delivery.get(3, TimeUnit.SECONDS)).isInstanceOfSatisfying(
                    DeliveryResult.Rejected.class, rejected -> {
                        assertThat(rejected.isRetryable()).isTrue();
                        assertThat(rejected.reason()).isEqualTo(DeliveryReason.SHUTDOWN);
                    });
        } finally {
            response.complete(DeliveryResult.accepted());
        }
    }

    @ParameterizedTest
    @EnumSource
    void expiredDeadlineIsRejectedBeforeRequestPreparation(OtlpProtocol protocol) throws InterruptedException {
        var preparations = new AtomicInteger();
        var context = ConsumeContext.of(ClientMetadata.empty(), new Deadline(Instant.EPOCH));
        try (var client = OtlpExporter.of(protocol).withHeaders(() -> {
            preparations.incrementAndGet();
            return Map.of();
        }).open()) {
            assertThat(client.export(context, Payload.of(EMPTY)))
                    .isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected ->
                            assertThat(rejected.reason()).isEqualTo(DeliveryReason.TIMEOUT));
            assertThat(preparations.get()).isZero();
        }
    }

    @ParameterizedTest
    @EnumSource
    void anExportCancelledDuringItsPreparationIsNotSent(OtlpProtocol protocol) throws Exception {
        var received = new AtomicInteger();
        var server = server(protocol, (_, _) -> {
            received.incrementAndGet();
            return DeliveryResult.accepted();
        });
        var preparations = new AtomicInteger();
        try (var client = exporter(protocol, server).withHeaders(() -> {
            if (preparations.incrementAndGet() == 2) {
                Thread.currentThread().interrupt();
            }
            return Map.of();
        }).open()) {
            // Opens the connection, over which a request would leave at once.
            client.export(EMPTY);

            assertThatThrownBy(() -> client.export(EMPTY)).isInstanceOf(InterruptedException.class);
            client.export(EMPTY);
            assertThat(received).hasValue(2);
        }
    }

    @ParameterizedTest
    @EnumSource
    void aFailureOfTheHeaderSupplierIsRetryable(OtlpProtocol protocol) throws InterruptedException {
        var server = server(protocol, (_, _) -> DeliveryResult.accepted());
        var calls = new AtomicInteger();
        try (var client = exporter(protocol, server).withHeaders(() -> {
            if (calls.incrementAndGet() == 1) {
                throw new IllegalStateException("no token");
            }
            return Map.of("authorization", "Bearer token");
        }).open()) {
            assertThat(client.export(EMPTY)).isInstanceOfSatisfying(DeliveryResult.Rejected.class, rejected -> {
                assertThat(rejected.isRetryable()).isTrue();
                assertThat(rejected.message()).contains("no token");
            });
            assertThat(client.export(EMPTY)).isInstanceOf(DeliveryResult.Accepted.class);
        }
    }

    private static OtlpServer server(OtlpProtocol protocol, SignalConsumer<TracesData> consumer) {
        return cleanup.server(Loopback.receiver(protocol).open(SignalConsumers.of(TRACES, consumer)));
    }

    private static OtlpExporter exporter(OtlpProtocol protocol, OtlpServer server) {
        return Loopback.exporter(protocol, server.port());
    }
}
