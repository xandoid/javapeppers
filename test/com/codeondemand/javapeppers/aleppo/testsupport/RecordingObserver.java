package com.codeondemand.javapeppers.aleppo.testsupport;

import com.codeondemand.javapeppers.aleppo.common.FlowEventListener;
import com.codeondemand.javapeppers.aleppo.common.FlowNode;
import com.codeondemand.javapeppers.aleppo.connector.ConnectorListener;
import com.codeondemand.javapeppers.aleppo.connector.MultiplexConnector;
import com.codeondemand.javapeppers.aleppo.connector.MultiplexListener;
import com.codeondemand.javapeppers.aleppo.connector.RecordConnector;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Records every event it receives, from any of the aleppo listener interfaces
 * the tests need: connectors finishing, multiplexers finishing, and flow
 * events published by nodes.
 */
public class RecordingObserver implements ConnectorListener, MultiplexListener, FlowEventListener {

    /** One event: who sent it and what it carried. */
    public record Notification(Object source, Object arg) {
    }

    /** What a RecordConnector reports when it finishes. */
    public record ConnectorFinished(long delivered, boolean minRowsMet) {
    }

    private final List<Notification> received = new ArrayList<>();

    private synchronized void record(Object source, Object arg) {
        received.add(new Notification(source, arg));
        notifyAll();
    }

    @Override
    public void connectorFinished(RecordConnector connector, long delivered, boolean minRowsMet) {
        record(connector, new ConnectorFinished(delivered, minRowsMet));
    }

    @Override
    public void allConnectorsFinished(MultiplexConnector multiplexer) {
        record(multiplexer, null);
    }

    @Override
    public void flowEvent(FlowNode source, Object event) {
        record(source, event);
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
