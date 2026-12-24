package dev.nthings.otlp4j.samples;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class EmbeddedPipelineDemoTest {

    @Test
    void masksTheUserIds() {
        var masked = EmbeddedPipelineDemo.redactEnduserId(EmbeddedPipelineDemo.sampleTraces());

        assertThat(masked.spans()).extracting(span -> span.attributes().getString("enduser.id"))
                .containsExactly("***");
    }
}
