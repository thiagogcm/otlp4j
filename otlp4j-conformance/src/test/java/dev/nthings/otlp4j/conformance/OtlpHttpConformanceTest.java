package dev.nthings.otlp4j.conformance;

import dev.nthings.otlp4j.testing.conformance.GatewayUnderTest;
import dev.nthings.otlp4j.testing.conformance.OtlpHttpConformanceSuite;
import dev.nthings.otlp4j.testing.conformance.Protocol;
import dev.nthings.otlp4j.testing.conformance.Scenario;
import org.junit.jupiter.api.AfterAll;

/// Runs the reusable OTLP/HTTP conformance suite against a gateway on the bundled transport.
final class OtlpHttpConformanceTest extends OtlpHttpConformanceSuite {

    @Override
    protected GatewayUnderTest boot(Scenario scenario, Protocol protocol) {
        return Otlp4jGatewayUnderTest.boot(scenario, Protocol.HTTP);
    }

    @AfterAll
    static void stopGateways() {
        Otlp4jGatewayUnderTest.stopClosed();
    }
}
