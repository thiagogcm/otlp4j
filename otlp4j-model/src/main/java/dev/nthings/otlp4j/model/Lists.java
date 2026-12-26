package dev.nthings.otlp4j.model;

import java.util.ArrayList;
import java.util.List;

/// How the builders collect the elements of a list. They start with an immutable one, which most of them never change.
final class Lists {

    private Lists() {}

    /// Adds an element to a list that is either immutable or came from here.
    ///
    /// @return the list to go on with
    static <E> List<E> append(List<E> list, E element) {
        var own = list instanceof ArrayList<E> mine ? mine : new ArrayList<>(list);
        own.add(element);
        return own;
    }
}
