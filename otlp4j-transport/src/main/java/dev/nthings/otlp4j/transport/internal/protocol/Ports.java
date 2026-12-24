package dev.nthings.otlp4j.transport.internal.protocol;

/// The check for a TCP port that receivers and exporters make.
public final class Ports {

    private Ports() {}

    public static int requireValid(int port) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        return port;
    }
}
