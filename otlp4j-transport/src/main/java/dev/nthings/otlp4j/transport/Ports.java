package dev.nthings.otlp4j.transport;


/// The check for a TCP port that both configurations make.
final class Ports {

    private Ports() {}

    static int requireValid(int port) {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + port);
        }
        return port;
    }
}
