package com.codeondemand.javapeppers.aleppo.testsupport;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Observable;
import java.util.Observer;

/**
 * Records every notification it receives.
 * <p>
 * This is the only place the aleppo tests touch java.util.Observer. When the
 * Observer/Observable migration lands, adapt this class to the new listener
 * interface and the tests' assertions should not need to change.
 */
@SuppressWarnings("deprecation")
public class RecordingObserver implements Observer {

    /** One notification: who sent it and what it carried. */
    public record Notification(Object source, Object arg) {
    }

    private final List<Notification> received = new ArrayList<>();

    @Override
    public synchronized void update(Observable source, Object arg) {
        received.add(new Notification(source, arg));
        notifyAll();
    }

    public synchronized List<Notification> notifications() {
        return List.copyOf(received);
    }

    /** Waits until at least {@code count} notifications have arrived, or the timeout passes. */
    public synchronized List<Notification> await(int count, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (received.size() < count) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                break;
            }
            wait(Math.max(1, left / 1_000_000));
        }
        return List.copyOf(received);
    }
}
