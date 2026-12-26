package dev.nthings.otlp4j.codec;

/// Bytes that are not the protobuf message they should be.
final class MalformedMessageException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    MalformedMessageException(String message) {
        super(message);
    }
}
