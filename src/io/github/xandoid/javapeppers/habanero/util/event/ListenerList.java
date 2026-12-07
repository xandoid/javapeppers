package io.github.xandoid.javapeppers.habanero.util.event;

import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * A thread-safe list of listeners of one type, used in place of
 * java.util.Observable. Listeners are notified in the order they were added;
 * adding the same listener twice has no effect, as with Observable.
 *
 * @param <L> the listener interface
 */
public final class ListenerList<L> {

    private final CopyOnWriteArrayList<L> listeners = new CopyOnWriteArrayList<>();

    /** Adds a listener. Null and duplicate listeners are ignored. */
    public void add(L listener) {
        if (listener != null) {
            listeners.addIfAbsent(listener);
        }
    }

    public void remove(L listener) {
        listeners.remove(listener);
    }

    public int size() {
        return listeners.size();
    }

    /**
     * Delivers an event to every listener, e.g.
     * {@code listeners.fire(l -> l.somethingHappened(this))}. Safe to call
     * while listeners are being added or removed on other threads.
     */
    public void fire(Consumer<? super L> event) {
        for (L listener : listeners) {
            event.accept(listener);
        }
    }
}
