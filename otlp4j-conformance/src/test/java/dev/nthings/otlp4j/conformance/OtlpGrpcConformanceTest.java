package dev.nthings.otlp4j.conformance;

import dev.nthings.otlp4j.testing.conformance.GatewayUnderTest;
import dev.nthings.otlp4j.testing.conformance.OtlpGrpcConformanceSuite;
import dev.nthings.otlp4j.testing.conformance.Protocol;
import dev.nthings.otlp4j.testing.conformance.Scenario;
import org.junit.jupiter.api.AfterAll;

/// Runs the reusable OTLP/gRPC conformance suite against a gateway on the bundled transport.
final class OtlpGrpcConformanceTest extends OtlpGrpcConformanceSuite {

    @Override
    protected GatewayUnderTest boot(Scenario scenario, Protocol protocol) {
        return Otlp4jGatewayUnderTest.boot(scenario, Protocol.GRPC);
    }

    @AfterAll
    static void stopGateways() {
        Otlp4jGatewayUnderTest.stopClosed();
    }
}
