package dev.nthings.otlp4j.service.validation;

import java.util.List;
import java.util.stream.Collectors;

/// Thrown when a gateway is wired in a way that cannot work, with every problem found. It is thrown before
/// any component is created.
public final class GraphValidationException extends RuntimeException {

    private final transient List<Diagnostic> diagnostics;

    /// @param diagnostics the problems, at least one
    public GraphValidationException(List<Diagnostic> diagnostics) {
        super(summarize(diagnostics));
        this.diagnostics = List.copyOf(diagnostics);
    }

    /// @return the problems, in the order they were found
    public List<Diagnostic> diagnostics() {
        return diagnostics;
    }

    private static String summarize(List<Diagnostic> diagnostics) {
        return diagnostics.stream().map(diagnostic -> "\n  - " + diagnostic).collect(Collectors.joining("",
                "gateway configuration is invalid (" + diagnostics.size()
                        + (diagnostics.size() == 1 ? " diagnostic):" : " diagnostics):"), ""));
    }
}
