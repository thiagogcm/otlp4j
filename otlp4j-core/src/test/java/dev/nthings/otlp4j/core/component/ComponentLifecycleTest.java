package dev.nthings.otlp4j.core.component;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Closing a [Component] surfaces a drain failure instead of swallowing it.
class ComponentLifecycleTest {

    /// A minimal component whose shutdown stage is programmable.
    private static final class FakeComponent implements Component {

        private final CompletionStage<Void> shutdownStage;
        private final AtomicBoolean shutdownCalled = new AtomicBoolean();

        FakeComponent(CompletionStage<Void> shutdownStage) {
            this.shutdownStage = shutdownStage;
        }

        @Override
        public CompletionStage<Void> start() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> shutdown(ShutdownContext context) {
            shutdownCalled.set(true);
            return shutdownStage;
        }
    }

    @Test
    @DisplayName("close rethrows a drain failure wrapped in an IllegalStateException")
    void closeRethrowsFailure() {
        var cause = new IllegalStateException("drain boom");
        var component = new FakeComponent(CompletableFuture.failedFuture(cause));
        assertThatThrownBy(component::close)
                .isInstanceOf(IllegalStateException.class)
                .hasRootCause(cause);
        assertThat(component.shutdownCalled).isTrue();
    }
}
