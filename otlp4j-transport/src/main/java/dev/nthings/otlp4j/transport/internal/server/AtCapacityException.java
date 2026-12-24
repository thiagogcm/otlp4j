package dev.nthings.otlp4j.transport.internal.server;

import java.io.IOException;

/// The receiver has no room for a request, or for the rest of its body.
final class AtCapacityException extends IOException {

    private static final long serialVersionUID = 1L;

    AtCapacityException() {
        super("receiver at capacity");
    }
}
