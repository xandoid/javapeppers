package io.github.xandoid.javapeppers.aleppo.connector;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import io.github.xandoid.javapeppers.aleppo.source.RecordSource;
import io.github.xandoid.javapeppers.aleppo.destination.RecordDestination;
import io.github.xandoid.javapeppers.aleppo.testsupport.CapturingWriter;
import io.github.xandoid.javapeppers.aleppo.testsupport.RecordingObserver;
import io.github.xandoid.javapeppers.aleppo.testsupport.RecordingObserver.Notification;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * ConnectorMultiplexer runs one RecordConnector thread per source and tells its
 * own observers once, after every connector has finished.
 */
class ConnectorMultiplexerTest {

    /**
     * ConnectorMultiplexer.initialize takes concrete RecordSources, so this is a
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
        ConnectorMultiplexer mux = new ConnectorMultiplexer();
        RecordingObserver observer = new RecordingObserver();
        mux.addListener(observer);

        mux.initialize(
                new RecordSource[]{
                        new GatedSource(gate, record("S", "a"), record("S", "a")),
                        new GatedSource(gate, record("S", "b"), record("S", "b"), record("S", "b"))},
                out.destination(),
                new RecordProcessor[0]);
        // Only now let the connector threads run, so they finish after setup
        // completes (the opposite order is covered by
        // observersHearOnceEvenIfEveryConnectorFinishesBeforeSetupDoes).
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

    /**
     * Forces the start-up race: initialize() can't finish its setup until
     * every connector has already finished.
     */
    static class SlowSetupMultiplexer extends ConnectorMultiplexer {
        private final CountDownLatch allFinished;

        SlowSetupMultiplexer(int connectors) {
            allFinished = new CountDownLatch(connectors);
        }

        @Override
        public synchronized void connectorFinished(RecordConnector connector, long delivered, boolean minRowsMet) {
            super.connectorFinished(connector, delivered, minRowsMet);
            allFinished.countDown();
        }

        @Override
        public void initialized() {
            // Not synchronized: waiting while holding the lock would block
            // connectorFinished and deadlock.
            try {
                allFinished.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            super.initialized();
        }
    }

    @Test
    void observersHearOnceEvenIfEveryConnectorFinishesBeforeSetupDoes() throws Exception {
        CountDownLatch open = new CountDownLatch(0);
        var out = CapturingWriter.destination();
        ConnectorMultiplexer mux = new SlowSetupMultiplexer(2);
        RecordingObserver observer = new RecordingObserver();
        mux.addListener(observer);

        mux.initialize(
                new RecordSource[]{new GatedSource(open, record("S", "a")), new GatedSource(open, record("S", "b"))},
                out.destination(),
                new RecordProcessor[0]);

        assertEquals(1, observer.await(1, Duration.ofSeconds(5)).size(), "the 'all done' notification never came");
        Thread.sleep(100);
        assertEquals(1, observer.notifications().size(), "notified more than once");
    }

    @Test
    void initializingWithNoSourcesNotifiesAtOnce() throws Exception {
        ConnectorMultiplexer mux = new ConnectorMultiplexer();
        RecordingObserver observer = new RecordingObserver();
        mux.addListener(observer);

        mux.initialize(new RecordSource[0], CapturingWriter.destination().destination(), new RecordProcessor[0]);

        assertEquals(1, observer.await(1, Duration.ofSeconds(5)).size());
    }

    @Test
    void pairedSourcesAndDestinationsEachGetTheirOwnRecords() throws Exception {
        CountDownLatch open = new CountDownLatch(0);
        var first = CapturingWriter.destination();
        var second = CapturingWriter.destination();
        ConnectorMultiplexer mux = new ConnectorMultiplexer();
        RecordingObserver observer = new RecordingObserver();
        mux.addListener(observer);

        assertTrue(mux.initialize(
                new RecordSource[]{new GatedSource(open, record("S", "a")), new GatedSource(open, record("S", "b"))},
                new RecordDestination[]{first.destination(), second.destination()},
                new RecordProcessor[0]));

        assertEquals(1, observer.await(1, Duration.ofSeconds(5)).size());
        assertEquals(List.of("a"), first.writer().records().stream().map(r -> field(r, "S")).toList());
        assertEquals(List.of("b"), second.writer().records().stream().map(r -> field(r, "S")).toList());
    }

    @Test
    void mismatchedSourceAndDestinationCountsAreRejected() throws Exception {
        CountDownLatch open = new CountDownLatch(0);
        var out = CapturingWriter.destination();
        ConnectorMultiplexer mux = new ConnectorMultiplexer();
        RecordingObserver observer = new RecordingObserver();
        mux.addListener(observer);

        assertFalse(mux.initialize(
                new RecordSource[]{new GatedSource(open, record("S", "a")), new GatedSource(open, record("S", "b"))},
                new RecordDestination[]{out.destination()},
                new RecordProcessor[0]));

        // Nothing ran, so nothing is written and nobody is told it finished.
        Thread.sleep(200);
        assertTrue(out.writer().written().isEmpty());
        assertTrue(observer.notifications().isEmpty());
    }

    @Test
    void oneSourceFeedsEveryDestination() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        var first = CapturingWriter.destination();
        var second = CapturingWriter.destination();
        ConnectorMultiplexer mux = new ConnectorMultiplexer();
        RecordingObserver observer = new RecordingObserver();
        mux.addListener(observer);

        mux.initialize(
                new GatedSource(gate, record("S", "x"), record("S", "y")),
                new RecordDestination[]{first.destination(), second.destination()},
                new RecordProcessor[0]);
        gate.countDown();

        assertEquals(1, observer.await(1, Duration.ofSeconds(10)).size());
        assertEquals(List.of("x", "y"), first.writer().records().stream().map(r -> field(r, "S")).toList());
        assertEquals(List.of("x", "y"), second.writer().records().stream().map(r -> field(r, "S")).toList());
    }

    @Test
    @SuppressWarnings("removal")
    void theOldNameStillWorksUntil3() {
        ConnectorMultiplexer m = new MultiplexConnector();

        assertTrue(m.setMode(RecordConnector.CONNECT_MODE_DUPLICATE), "it is a ConnectorMultiplexer");
    }
}
