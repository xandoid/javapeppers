package io.github.xandoid.javapeppers.habanero.util.event;

import io.github.xandoid.javapeppers.habanero.util.misc.UtlRunnable;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** ListenerList, the shared listener registry, and UtlRunnable, which uses it. */
class ListenerListTest {

    @Test
    void notifiesListenersInTheOrderAdded() {
        ListenerList<Consumer<String>> list = new ListenerList<>();
        List<String> heard = new ArrayList<>();
        list.add(s -> heard.add("first:" + s));
        list.add(s -> heard.add("second:" + s));

        list.fire(l -> l.accept("x"));

        assertEquals(List.of("first:x", "second:x"), heard);
    }

    @Test
    void ignoresNullAndDuplicateListeners() {
        ListenerList<Consumer<String>> list = new ListenerList<>();
        Consumer<String> l = s -> { };
        list.add(l);
        list.add(l);
        list.add(null);

        assertEquals(1, list.size());
    }

    @Test
    void removedListenersAreNotNotified() {
        ListenerList<Consumer<String>> list = new ListenerList<>();
        List<String> heard = new ArrayList<>();
        Consumer<String> l = heard::add;
        list.add(l);
        list.remove(l);

        list.fire(x -> x.accept("x"));

        assertEquals(List.of(), heard);
    }

    @Test
    void aListenerAddedWhileFiringIsSafeAndHearsTheNextEvent() {
        ListenerList<Consumer<String>> list = new ListenerList<>();
        List<String> heard = new ArrayList<>();
        list.add(s -> list.add(t -> heard.add("late:" + t)));

        assertDoesNotThrow(() -> list.fire(l -> l.accept("one")));
        list.fire(l -> l.accept("two"));

        assertEquals(List.of("late:two"), heard);
    }

    // ---- UtlRunnable ------------------------------------------------------------------

    /** A UtlRunnable that signals an event when run. */
    static class Signalling extends UtlRunnable {
        @Override
        public void run() {
            fireEvent();
        }
    }

    @Test
    void utlRunnableTellsItsListeners() {
        Signalling r = new Signalling();
        List<UtlRunnable> heard = new ArrayList<>();
        r.addListener(heard::add);

        r.run();

        assertEquals(1, heard.size());
        assertSame(r, heard.get(0));
    }
}
