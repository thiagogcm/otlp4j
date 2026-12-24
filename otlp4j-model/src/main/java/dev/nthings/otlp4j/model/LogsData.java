package dev.nthings.otlp4j.model;

import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/// A batch of log records, grouped by [Resource] and then by [InstrumentationScope].
public record LogsData(List<ResourceLogs> resourceLogs) implements SignalData {

    public LogsData {
        resourceLogs = List.copyOf(resourceLogs);
    }

    /// Wraps `logRecords` under one `resource` and `scope`.
    public static LogsData of(Resource resource, InstrumentationScope scope, List<LogRecord> logRecords) {
        return new LogsData(List.of(new ResourceLogs(resource, "", List.of(new ScopeLogs(scope, "", logRecords)))));
    }

    /// Wraps `logRecords` under one `resource` and `scope`.
    public static LogsData of(Resource resource, InstrumentationScope scope, LogRecord... logRecords) {
        return of(resource, scope, List.of(logRecords));
    }

    /// All log records in the batch, as a new list. [#forEachLogRecord] visits them without allocating one.
    public List<LogRecord> logRecords() {
        return resourceLogs.stream()
                .flatMap(rl -> rl.scopeLogs().stream())
                .flatMap(sl -> sl.logRecords().stream())
                .toList();
    }

    public void forEachLogRecord(Consumer<? super LogRecord> action) {
        Objects.requireNonNull(action, "action");
        for (var resource : resourceLogs) {
            for (var scope : resource.scopeLogs()) {
                for (var logRecord : scope.logRecords()) {
                    action.accept(logRecord);
                }
            }
        }
    }

    public int logRecordCount() {
        var count = 0;
        for (var resource : resourceLogs) {
            for (var scope : resource.scopeLogs()) {
                count += scope.logRecords().size();
            }
        }
        return count;
    }

    @Override
    public long itemCount() {
        return logRecordCount();
    }

    /// Replaces every resource with `mapper`'s result, which must be non-null.
    public LogsData mapResources(UnaryOperator<Resource> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceLogs(Rewrites.map(resourceLogs, group -> group.withResource(
                Objects.requireNonNull(mapper.apply(group.resource()), "mapper returned null"))));
    }

    /// Keeps only the groups whose resource `keep` accepts. The log records of a rejected resource go with it.
    public LogsData filterResources(Predicate<? super Resource> keep) {
        Objects.requireNonNull(keep, "keep");
        return withResourceLogs(Rewrites.filter(resourceLogs, group -> keep.test(group.resource())));
    }

    /// Replaces every log record with `mapper`'s result, which must be non-null.
    public LogsData mapLogRecords(UnaryOperator<LogRecord> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return withResourceLogs(Rewrites.map(resourceLogs, resource -> resource.withScopeLogs(
                Rewrites.map(resource.scopeLogs(), scope -> scope.withLogRecords(
                        Rewrites.map(scope.logRecords(), mapper))))));
    }

    /// Keeps only the log records that `keep` accepts, and removes the groups that this leaves empty.
    public LogsData filterLogRecords(Predicate<? super LogRecord> keep) {
        Objects.requireNonNull(keep, "keep");
        return withResourceLogs(Rewrites.prune(
                resourceLogs,
                resource -> resource.withScopeLogs(Rewrites.prune(
                        resource.scopeLogs(),
                        scope -> scope.withLogRecords(Rewrites.filter(scope.logRecords(), keep)),
                        scope -> scope.logRecords().isEmpty())),
                resource -> resource.scopeLogs().stream().allMatch(scope -> scope.logRecords().isEmpty())));
    }

    private LogsData withResourceLogs(List<ResourceLogs> replacement) {
        return replacement == resourceLogs ? this : new LogsData(replacement);
    }

    /// The log records of one resource.
    public record ResourceLogs(Resource resource, String schemaUrl, List<ScopeLogs> scopeLogs) {
        public ResourceLogs {
            scopeLogs = List.copyOf(scopeLogs);
        }

        ResourceLogs withResource(Resource replacement) {
            return replacement == resource ? this : new ResourceLogs(replacement, schemaUrl, scopeLogs);
        }

        ResourceLogs withScopeLogs(List<ScopeLogs> replacement) {
            return replacement == scopeLogs ? this : new ResourceLogs(resource, schemaUrl, replacement);
        }
    }

    /// The log records of one instrumentation scope.
    public record ScopeLogs(
            InstrumentationScope scope, String schemaUrl, List<LogRecord> logRecords) {
        public ScopeLogs {
            logRecords = List.copyOf(logRecords);
        }

        ScopeLogs withLogRecords(List<LogRecord> replacement) {
            return replacement == logRecords ? this : new ScopeLogs(scope, schemaUrl, replacement);
        }
    }
}
