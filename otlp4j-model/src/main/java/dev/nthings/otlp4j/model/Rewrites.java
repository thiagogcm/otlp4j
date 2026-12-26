package dev.nthings.otlp4j.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;

/// The list operations behind the `map…` and `filter…` methods of the batches. Each returns `source` itself when no
/// element changed, so that a batch that stays the same is not copied.
final class Rewrites {

    private Rewrites() {}

    static <E> List<E> map(List<E> source, UnaryOperator<E> mapper) {
        return rewrite(source, element -> Objects.requireNonNull(mapper.apply(element), "mapper returned null"));
    }

    static <E> List<E> mapOrRemove(List<E> source, Function<? super E, @Nullable E> mapper) {
        return rewrite(source, mapper);
    }

    static <E> List<E> filter(List<E> source, Predicate<? super E> keep) {
        return rewrite(source, element -> keep.test(element) ? element : null);
    }

    /// Rewrites every group, and removes a group that this left `empty`. One that was already empty stays.
    static <G> List<G> prune(List<G> source, UnaryOperator<G> rewrite, Predicate<G> empty) {
        return rewrite(source, group -> {
            var rewritten = rewrite.apply(group);
            return rewritten != group && empty.test(rewritten) ? null : rewritten;
        });
    }

    /// Replaces each element with the result of `step`, or removes it when that is null.
    private static <E> List<E> rewrite(List<E> source, Function<? super E, @Nullable E> step) {
        List<E> changed = null;
        for (var i = 0; i < source.size(); i++) {
            var element = source.get(i);
            var replacement = step.apply(element);
            if (changed == null) {
                if (replacement == element) {
                    continue;
                }
                changed = new ArrayList<>(source.size());
                changed.addAll(source.subList(0, i));
            }
            if (replacement != null) {
                changed.add(replacement);
            }
        }
        return changed == null ? source : changed;
    }
}
