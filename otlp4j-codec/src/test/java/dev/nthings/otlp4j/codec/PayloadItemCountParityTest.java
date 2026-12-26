package dev.nthings.otlp4j.codec;

import static dev.nthings.otlp4j.codec.WireMapper.LOGS;
import static dev.nthings.otlp4j.codec.WireMapper.METRICS;
import static dev.nthings.otlp4j.codec.WireMapper.PROFILES;
import static dev.nthings.otlp4j.codec.WireMapper.TRACES;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.MessageLite;
import dev.nthings.otlp4j.model.LogRecord;
import dev.nthings.otlp4j.model.LogsData;
import dev.nthings.otlp4j.model.ProfilesData;
import dev.nthings.otlp4j.model.SignalData;
import dev.nthings.otlp4j.model.Span;
import dev.nthings.otlp4j.testing.Fixtures;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// A payload counts the same items whether it holds a protobuf request or the domain batch.
@DisplayName("Payload item count parity")
class PayloadItemCountParityTest {

    @DisplayName("traces item count agrees across proto-backed and domain-backed payloads")
    @Test
    void traces() {
        var batch = Fixtures.traceData(
                Fixtures.span("a", Span.Kind.SERVER),
                Fixtures.span("b", Span.Kind.CLIENT),
                Fixtures.span("c", Span.Kind.INTERNAL));
        assertParity(TRACES, batch, 3L);
    }

    @DisplayName("metrics data point count agrees across proto-backed and domain-backed payloads")
    @Test
    void metrics() {
        var batch = Fixtures.metricsData(Fixtures.metric("m1"), Fixtures.metric("m2"));
        assertParity(METRICS, batch, 2L);
    }

    @DisplayName("logs record count agrees, with more than one scope per resource")
    @Test
    void logs() {
        var record = Fixtures.logRecord("body", LogRecord.Severity.INFO);
        var scope = Fixtures.testScope();
        var resource = Fixtures.checkoutResource();
        var scopeA = new LogsData.ScopeLogs(scope, "", List.of(record, record));
        var scopeB = new LogsData.ScopeLogs(scope, "", List.of(record));
        var batch = new LogsData(List.of(new LogsData.ResourceLogs(resource, "", List.of(scopeA, scopeB))));
        assertParity(LOGS, batch, 3L);
    }

    @DisplayName("profiles count agrees, with more than one scope per resource")
    @Test
    void profiles() {
        var profile = Fixtures.profile("0102030405060708090a0b0c0d0e0f10");
        var scope = Fixtures.testScope();
        var resource = Fixtures.checkoutResource();
        var scopeA = new ProfilesData.ScopeProfiles(scope, "", List.of(profile, profile));
        var scopeB = new ProfilesData.ScopeProfiles(scope, "", List.of(profile));
        var batch = new ProfilesData(
                List.of(new ProfilesData.ResourceProfiles(resource, "", List.of(scopeA, scopeB))));
        assertParity(PROFILES, batch, 3L);
    }

    private static <T extends SignalData, REQ extends MessageLite> void assertParity(
            WireMapper<T, REQ> mapper, T batch, long expected) {
        var request = mapper.toProto(batch);
        var proto = new ReceivedRequestPayload<>(mapper.codec(), WireBytes.of(request.toByteArray()));
        var domain = new DomainRequestPayload<>(mapper.codec(), batch);

        assertThat(proto.itemCount()).as("proto-backed item count").isEqualTo(expected);
        assertThat(domain.itemCount()).as("domain-backed item count").isEqualTo(expected);
    }
}
