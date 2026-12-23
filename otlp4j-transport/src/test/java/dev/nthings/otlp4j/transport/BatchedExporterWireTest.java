package dev.nthings.otlp4j.transport;

import static dev.nthings.otlp4j.core.signal.SignalDescriptor.PROFILES;
import static dev.nthings.otlp4j.core.signal.SignalDescriptor.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import dev.nthings.otlp4j.core.policy.BatchPolicy;
import dev.nthings.otlp4j.core.policy.DeliveryQueuePolicy;
import dev.nthings.otlp4j.core.policy.OverflowPolicy;
import dev.nthings.otlp4j.core.result.DeliveryResult;
import dev.nthings.otlp4j.core.signal.SignalDescriptor;
import dev.nthings.otlp4j.model.InstrumentationScope;
import dev.nthings.otlp4j.model.Profile;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.service.Pipeline;
import dev.nthings.otlp4j.testing.Fixtures;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/// What an exporter's batching puts on the wire. The destination is an [OtlpReceiver] that accepts no
/// request above the exporter's limit, so an oversized batch fails the test as it would in production.
@Timeout(60)
@DisplayName("Batched OTLP exporter")
class BatchedExporterWireTest {

    private static final Duration BUDGET = Duration.ofSeconds(10);
    private static final int REQUEST_LIMIT = 64 * 1024;
    /// Longer than the test, so that only size or a flush makes a batch ready.
    private static final Duration NEVER = Duration.ofHours(1);

    @RegisterExtension
    static final WireCleanup cleanup = new WireCleanup();

    /// Starts a destination that records each request it accepts, and a pipeline exporting to it.
    private static <T> Pipeline<T> pipeline(SignalDescriptor<T> signal, OtlpProtocol protocol, List<T> requests) {
        var destination = cleanup.receiver(OtlpReceiver.builder()
                .config(OtlpReceiverConfig.builder()
                        .protocol(protocol)
                        .ephemeralPort()
                        .maxInboundMessageSizeBytes(REQUEST_LIMIT)
                        .build())
                .route(signal, (context, payload) -> {
                    requests.add(payload.data());
                    return DeliveryResult.accepted(Consumers.PROV);
                })
                .build()
                .start());
        var exporter = OtlpExporterConfig.builder()
                .protocol(protocol)
                .endpoint("127.0.0.1", destination.port())
                .maxRequestBytes(REQUEST_LIMIT)
                .queue(new DeliveryQueuePolicy(16 * 1024 * 1024, 1, OverflowPolicy.FAIL,
                        new BatchPolicy(REQUEST_LIMIT, 1024 * 1024, NEVER, List.of()), null))
                .build();
        var pipeline = cleanup.client(Pipeline.builder(signal).to(new OtlpExporterFactory(), exporter).build());
        pipeline.start();
        return pipeline;
    }

    private static <T> void submit(Pipeline<T> pipeline, T batch) throws InterruptedException {
        assertThat(pipeline.submit(batch)).isInstanceOf(DeliveryResult.Accepted.class);
    }

    private static void flush(Pipeline<?> pipeline) {
        assertThat(pipeline.flush(BUDGET).isSuccess()).isTrue();
    }

    private static TracesData spans(int from, int to) {
        return Fixtures.traceData(IntStream.range(from, to)
                .mapToObj(i -> Fixtures.span("span-" + i, Span.Kind.SERVER))
                .toArray(Span[]::new));
    }

    @ParameterizedTest
    @EnumSource(OtlpProtocol.class)
    @DisplayName("small submissions share one request")
    void smallSubmissionsShareOneRequest(OtlpProtocol protocol) throws InterruptedException {
        var requests = new CopyOnWriteArrayList<TracesData>();
        var pipeline = pipeline(TRACES, protocol, requests);

        for (var i = 0; i < 10; i++) {
            submit(pipeline, spans(i, i + 1));
        }
        flush(pipeline);

        assertThat(requests).singleElement().satisfies(request ->
                assertThat(request.spans()).isEqualTo(spans(0, 10).spans()));
    }

    @ParameterizedTest
    @EnumSource(OtlpProtocol.class)
    @DisplayName("a submission above the request limit arrives whole, in requests within the limit")
    void aLargeSubmissionIsSplitToTheRequestLimit(OtlpProtocol protocol) throws InterruptedException {
        var requests = new CopyOnWriteArrayList<TracesData>();
        var pipeline = pipeline(TRACES, protocol, requests);

        submit(pipeline, spans(0, 3_000));
        flush(pipeline);

        assertThat(requests).hasSizeGreaterThan(1);
        assertThat(requests.stream().flatMap(request -> request.spans().stream()))
                .containsExactlyElementsOf(spans(0, 3_000).spans());
    }

    @Test
    @DisplayName("profiles from several submissions share requests within the limit and keep their dictionary entries")
    void profilesShareRequestsWithinTheLimit() throws InterruptedException {
        var requests = new CopyOnWriteArrayList<ProfilesData>();
        var pipeline = pipeline(PROFILES, OtlpProtocol.GRPC, requests);
        var sent = new ArrayList<Profile>();

        for (var i = 0; i < 40; i++) {
            var profile = profile(i, 4 * 1024);
            sent.add(profile);
            submit(pipeline, ProfilesData.of(Resource.EMPTY, InstrumentationScope.of("profiler"), List.of(profile)));
        }
        flush(pipeline);

        assertThat(requests).hasSizeBetween(3, 10);
        assertThat(requests.stream().flatMap(request -> request.profiles().stream()))
                .containsExactlyElementsOf(sent);
    }

    @Test
    @DisplayName("a single item above the request limit is refused while its sender can be told")
    void anIndivisibleItemAboveTheLimitIsRefused() throws InterruptedException {
        var requests = new CopyOnWriteArrayList<ProfilesData>();
        var pipeline = pipeline(PROFILES, OtlpProtocol.GRPC, requests);

        var result = pipeline.submit(ProfilesData.of(
                Resource.EMPTY, InstrumentationScope.of("profiler"), List.of(profile(1, 2 * REQUEST_LIMIT))));

        assertThat(result).isInstanceOf(DeliveryResult.Rejected.class);
    }

    /// A profile of about `payloadBytes` whose function name no other profile shares.
    private static Profile profile(int number, int payloadBytes) {
        var id = HexFormat.of().toHexDigits((long) number + 1).repeat(2);
        var frame = Profile.Location.builder()
                .addLine(new Profile.Line(new Profile.Function("function-" + id, "", "", 0L), 1L, 0L))
                .build();
        return Profile.builder()
                .profileId(id)
                .sampleType(new Profile.ValueType("cpu", "nanoseconds"))
                .addSample(Profile.Sample.builder()
                        .stack(new Profile.Stack(List.of(frame)))
                        .addValue(1L)
                        .build())
                .originalPayloadFormat("pprof")
                .originalPayload(new byte[payloadBytes])
                .build();
    }
}
