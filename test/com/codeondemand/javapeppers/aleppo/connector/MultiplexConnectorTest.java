package com.codeondemand.javapeppers.aleppo.connector;

import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.aleppo.common.RecordProcessor;
import com.codeondemand.javapeppers.aleppo.source.RecordSource;
import com.codeondemand.javapeppers.aleppo.destination.RecordDestination;
import com.codeondemand.javapeppers.aleppo.testsupport.CapturingWriter;
import com.codeondemand.javapeppers.aleppo.testsupport.RecordingObserver;
import com.codeondemand.javapeppers.aleppo.testsupport.RecordingObserver.Notification;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static com.codeondemand.javapeppers.aleppo.testsupport.Records.field;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * MultiplexConnector runs one RecordConnector thread per source and tells its
 * own observers once, after every connector has finished.
 */
class MultiplexConnectorTest {

    /**
     * MultiplexConnector.initialize takes concrete RecordSources, so this is a
     * RecordSource that serves records from memory. It waits on a gate before
     * serving anything, so the test controls when the connector threads finish.
     */
    static class GatedSource extends RecordSource {
        private final Deque<RecordCapsule> remaining;
        private final CountDownLatch gate;

        GatedSource(CountDownLatch gate, RecordCapsule... records) {
            this.gate = gate;
            this.remaining = new ArrayDeque<>(List.of(records));
        }

        @Override
        public synchronized RecordCapsule getNextRecord() {
            try {
                gate.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
            return remaining.pollFirst();
        }

        @Override
        public boolean closeSource() {
            return true;
        }
    }

    @Test
    void manySourcesFeedOneDestinationAndObserversHearOnceWhenAllAreDone() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        var out = CapturingWriter.destination();
        MultiplexConnector mux = new MultiplexConnector();
        RecordingObserver observer = new RecordingObserver();
        mux.addObserver(observer);

        mux.initialize(
                new RecordSource[]{
                        new GatedSource(gate, record("S", "a"), record("S", "a")),
                        new GatedSource(gate, record("S", "b"), record("S", "b"), record("S", "b"))},
                out.destination(),
                new RecordProcessor[0]);
        // Only now let the connector threads run. initialize() starts them
        // before it marks the multiplexer initialized, and update() won't
        // notify for a last connector that finishes before that point. That
        // race didn't reproduce in practice (thread start-up is slower), but
        // holding the sources back keeps the test deterministic regardless.
        gate.countDown();

        List<Notification> got = observer.await(1, Duration.ofSeconds(10));
        assertEquals(1, got.size(), "expected exactly one 'all done' notification");
        assertSame(mux, got.get(0).source());

        List<Object> sources = out.writer().records().stream().map(r -> field(r, "S")).sorted().toList();
        assertEquals(List.of("a", "a", "b", "b", "b"), sources);

        // No late duplicate notification.
        Thread.sleep(100);
        assertEquals(1, observer.notifications().size());
    }

    @Test
    void oneSourceFeedsEveryDestination() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        var first = CapturingWriter.destination();
        var second = CapturingWriter.destination();
        MultiplexConnector mux = new MultiplexConnector();
        RecordingObserver observer = new RecordingObserver();
        mux.addObserver(observer);

        mux.initialize(
                new GatedSource(gate, record("S", "x"), record("S", "y")),
                new RecordDestination[]{first.destination(), second.destination()},
                new RecordProcessor[0]);
        gate.countDown();

        assertEquals(1, observer.await(1, Duration.ofSeconds(10)).size());
        assertEquals(List.of("x", "y"), first.writer().records().stream().map(r -> field(r, "S")).toList());
        assertEquals(List.of("x", "y"), second.writer().records().stream().map(r -> field(r, "S")).toList());
    }
}
