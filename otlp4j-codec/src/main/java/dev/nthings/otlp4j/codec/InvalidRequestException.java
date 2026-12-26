package dev.nthings.otlp4j.codec;

/// Received bytes that are not the OTLP message they should be. The message says why, for the one who sent them.
public final class InvalidRequestException extends Exception {

    private static final long serialVersionUID = 1L;

    InvalidRequestException(String message, Throwable cause) {
        super(message, cause);
    }
}
