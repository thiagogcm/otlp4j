package dev.nthings.otlp4j.transport;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;

/// The parts of a `scheme://host[:port][/prefix]` endpoint URL.
///
/// @param port   the URL's own port, else that of its scheme: OTLP does not let an exporter put its default
///               port into a URL that has none
/// @param secure whether the scheme is `https`
record Endpoint(String host, int port, String path, boolean secure) {

    /// @throws IllegalArgumentException when `url` is no `http` or `https` URL with a host
    static Endpoint parse(String url) {
        URI uri;
        try {
            uri = new URI(url.strip());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("endpoint is not a valid URL: " + url, e);
        }
        if (uri.getScheme() == null) {
            throw new IllegalArgumentException("endpoint must be an absolute http:// or https:// URL: " + url);
        }
        var secure = switch (uri.getScheme().toLowerCase(Locale.ROOT)) {
            case "http" -> false;
            case "https" -> true;
            default -> throw new IllegalArgumentException("endpoint scheme must be http or https: " + url);
        };
        var host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("endpoint has no host: " + url);
        }
        // An IPv6 address comes in brackets, which are not part of it.
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        var port = uri.getPort() != -1 ? uri.getPort() : secure ? 443 : 80;
        return new Endpoint(host, port, uri.getRawPath() == null ? "" : uri.getRawPath(), secure);
    }
}
