package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.LOGS;
import static dev.nthings.otlp4j.codec.WireMapper.METRICS;
import static dev.nthings.otlp4j.codec.WireMapper.PROFILES;
import static dev.nthings.otlp4j.codec.WireMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.model.Attributes;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.MetricsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.Resource;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.model.TracesData;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Resource attributes of a payload")
class ResourceAttributesTest {

    private static final Resource RESOURCE_A =
            Resource.of(Attributes.builder().put("service.name", "checkout").put("tenant", "acme").build());
    private static final Resource RESOURCE_B = Resource.of(
            Attributes.builder().put("service.name", "payments").put("deployment.environment", "prod").build());

    @Test
    void traces() {
        var scope = Fixtures.testScope();
        var span = Fixtures.span("s", Span.Kind.SERVER);
        var batch = new TracesData(List.of(
                new TracesData.ResourceSpans(RESOURCE_A, "", List.of(new TracesData.ScopeSpans(scope, "", List.of(span)))),
                new TracesData.ResourceSpans(RESOURCE_B, "", List.of(new TracesData.ScopeSpans(scope, "", List.of(span))))));
        assertParity(TRACES, batch);
    }

    @Test
    void metrics() {
        var scope = Fixtures.testScope();
        var metric = Fixtures.metric("m");
        var batch = new MetricsData(List.of(
                new MetricsData.ResourceMetrics(RESOURCE_A, "", List.of(new MetricsData.ScopeMetrics(scope, "", List.of(metric)))),
                new MetricsData.ResourceMetrics(RESOURCE_B, "", List.of(new MetricsData.ScopeMetrics(scope, "", List.of(metric))))));
        assertParity(METRICS, batch);
    }

    @Test
    void logs() {
        var scope = Fixtures.testScope();
        var record = Fixtures.logRecord("body", LogRecord.Severity.INFO);
        var batch = new LogsData(List.of(
                new LogsData.ResourceLogs(RESOURCE_A, "", List.of(new LogsData.ScopeLogs(scope, "", List.of(record)))),
                new LogsData.ResourceLogs(RESOURCE_B, "", List.of(new LogsData.ScopeLogs(scope, "", List.of(record))))));
        assertParity(LOGS, batch);
    }

    @Test
    void profiles() {
        var scope = Fixtures.testScope();
        var profile = Fixtures.profile("0102030405060708090a0b0c0d0e0f10");
        var batch = new ProfilesData(List.of(
                new ProfilesData.ResourceProfiles(RESOURCE_A, "", List.of(new ProfilesData.ScopeProfiles(scope, "", List.of(profile)))),
                new ProfilesData.ResourceProfiles(RESOURCE_B, "", List.of(new ProfilesData.ScopeProfiles(scope, "", List.of(profile))))));
        assertParity(PROFILES, batch);
    }

    private static <T extends SignalData, REQ extends MessageLite> void assertParity(
            WireMapper<T, REQ> mapper, T batch) {
        var proto = new ReceivedRequestPayload<>(mapper.codec(), WireBytes.of(mapper.toProto(batch).toByteArray()));
        var domain = new DomainRequestPayload<>(mapper.codec(), batch);

        assertThat(proto.resourceAttributes()).containsExactly(RESOURCE_A.attributes(), RESOURCE_B.attributes());
        assertThat(domain.resourceAttributes()).containsExactly(RESOURCE_A.attributes(), RESOURCE_B.attributes());
        assertThat(proto.isDecoded()).isFalse();
    }
}
