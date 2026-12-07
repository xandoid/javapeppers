package io.github.xandoid.javapeppers.aleppo.connector;

import io.github.xandoid.javapeppers.aleppo.builder.DelimiterBuilder;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.testsupport.CapturingWriter;
import io.github.xandoid.javapeppers.aleppo.testsupport.FnProcessor;
import io.github.xandoid.javapeppers.aleppo.testsupport.ListSource;
import io.github.xandoid.javapeppers.aleppo.testsupport.RecordingObserver;
import io.github.xandoid.javapeppers.aleppo.testsupport.RecordingObserver.ConnectorFinished;
import io.github.xandoid.javapeppers.aleppo.testsupport.RecordingObserver.Notification;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pins how a RecordConnector moves records from a source, through its
 * processors, to its destinations, and what it tells its observers.
 */
class RecordConnectorTest {

    private static ListSource numbered(int count) {
        return new ListSource(IntStream.rangeClosed(1, count)
                .mapToObj(n -> record("N", n))
                .toList());
    }

    private static List<Object> values(List<RecordCapsule> records, String name) {
        return records.stream().map(r -> field(r, name)).toList();
    }

    /** Appends {@code tag} to the record's TRACE field. */
    private static FnProcessor tracer(String tag) {
        return new FnProcessor(r -> {
            Object prev = field(r, "TRACE");
            r.removeField("TRACE");
            r.addDataCapsule(new DataCapsule("TRACE", (prev == null ? "" : prev) + tag), false);
            return r;
        });
    }

    @Test
    void movesEveryRecordThroughProcessorsInOrderToTheDestination() {
        var out = CapturingWriter.destination();
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), out.destination());
        conn.addProcess(tracer("a"));
        conn.addProcess(tracer("b"));

        conn.moveAll();

        List<RecordCapsule> got = out.writer().records();
        assertEquals(List.of(1, 2, 3), values(got, "N"));
        assertEquals(List.of("ab", "ab", "ab"), values(got, "TRACE"));
    }

    @Test
    void moveAllCountsTheFinalEmptyReadAsAMove() {
        // Current behavior: moveRecord() increments its counter even on the
        // read that finds the source empty, so 3 records report 4 moves.
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), CapturingWriter.destination().destination());

        assertEquals(4L, conn.moveAll());
    }

    @Test
    void processorReturningNullDropsThatRecordButTheFlowContinues() {
        var out = CapturingWriter.destination();
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(5), out.destination());
        conn.addProcess(new FnProcessor(r -> ((Integer) field(r, "N")) % 2 == 0 ? null : r));
        RecordingObserver observer = new RecordingObserver();
        conn.addConnectorListener(observer);

        conn.run();

        assertEquals(List.of(1, 3, 5), values(out.writer().records(), "N"));
        assertEquals(new ConnectorFinished(3, true), observer.notifications().get(0).arg());
    }

    @Test
    void processorThrowingStopsTheFlow() {
        var out = CapturingWriter.destination();
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(5), out.destination());
        conn.addProcess(new FnProcessor(r -> {
            if ((Integer) field(r, "N") == 2) {
                throw new IllegalStateException("boom");
            }
            return r;
        }));

        conn.moveAll();

        assertEquals(List.of(1), values(out.writer().records(), "N"));
    }

    @Test
    void maxRowsLimitsHowManyRecordsAreRead() {
        var out = CapturingWriter.destination();
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(5), out.destination());
        conn.setMaxRows(2);

        assertEquals(2L, conn.moveAll());
        assertEquals(List.of(1, 2), values(out.writer().records(), "N"));
    }

    @Test
    void moveAllReturnsMinusOneWhenMinRowsIsNotMet() {
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), CapturingWriter.destination().destination());
        conn.setMinRows(10);

        assertEquals(-1L, conn.moveAll());
    }

    @Test
    void minRowsCountsRecordsReadNotMoveAttempts() {
        RecordConnector exactlyEnough = new RecordConnector();
        exactlyEnough.initialize(numbered(3), CapturingWriter.destination().destination());
        exactlyEnough.setMinRows(3);

        RecordConnector oneShort = new RecordConnector();
        oneShort.initialize(numbered(3), CapturingWriter.destination().destination());
        oneShort.setMinRows(4);

        assertEquals(4L, exactlyEnough.moveAll());
        assertEquals(-1L, oneShort.moveAll());
    }

    @Test
    void recordsDroppedByAProcessorStillCountTowardMinRows() {
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), CapturingWriter.destination().destination());
        conn.addProcess(new FnProcessor(r -> null));
        conn.setMinRows(3);

        assertEquals(4L, conn.moveAll());
    }

    @Test
    void duplicateModeSendsEveryRecordToEveryDestination() {
        var first = CapturingWriter.destination();
        var second = CapturingWriter.destination();
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), first.destination());
        conn.addDestination(second.destination());

        conn.moveAll();

        assertEquals(List.of(1, 2, 3), values(first.writer().records(), "N"));
        assertEquals(List.of(1, 2, 3), values(second.writer().records(), "N"));
    }

    @Test
    void splitModeDealsRecordsRoundRobin() {
        var first = CapturingWriter.destination();
        var second = CapturingWriter.destination();
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(4), first.destination());
        conn.addDestination(second.destination());
        conn.setMode(RecordConnector.CONNECT_MODE_SPLIT);

        conn.moveAll();

        assertEquals(List.of(1, 3), values(first.writer().records(), "N"));
        assertEquals(List.of(2, 4), values(second.writer().records(), "N"));
    }

    @Test
    void headerIsBuiltFromTheFirstRecordWhenDoHeaderIsSet() {
        var out = CapturingWriter.destination(new DelimiterBuilder("|"));
        RecordConnector conn = new RecordConnector();
        conn.initialize(ListSource.of(record("A", "x", "B", "y"), record("A", "z", "B", "w")),
                out.destination());
        conn.setDoHeader(true);

        conn.moveAll();

        assertEquals(List.of("A|B\n", "x|y\n", "z|w\n"), out.writer().written());
    }

    @Test
    void runNotifiesObserversOnceWithTheDeliveredCount() {
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), CapturingWriter.destination().destination());
        RecordingObserver observer = new RecordingObserver();
        conn.addConnectorListener(observer);

        conn.run();

        List<Notification> got = observer.notifications();
        assertEquals(1, got.size());
        assertSame(conn, got.get(0).source());
        assertEquals(new ConnectorFinished(3, true), got.get(0).arg());
    }

    @Test
    void runReportsMinRowsNotMet() {
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), CapturingWriter.destination().destination());
        conn.setMinRows(10);
        RecordingObserver observer = new RecordingObserver();
        conn.addConnectorListener(observer);

        conn.run();

        assertEquals(List.of(new ConnectorFinished(3, false)),
                observer.notifications().stream().map(Notification::arg).toList());
    }

    @Test
    void finishingClosesTheSourceAndDestinationsAndCallsDoneOnProcessors() {
        ListSource source = numbered(2);
        var out = CapturingWriter.destination();
        FnProcessor proc = new FnProcessor(r -> r);
        RecordConnector conn = new RecordConnector();
        conn.initialize(source, out.destination());
        conn.addProcess(proc);

        conn.moveAll();

        assertTrue(source.isClosed());
        assertEquals(1, out.writer().closeCount());
        assertEquals(1, proc.doneCount());
    }

    // ---- failures -------------------------------------------------------------------

    /** Accepts records until the one numbered {@code failAt}, which it rejects or throws on. */
    static class FailingWriter extends io.github.xandoid.javapeppers.aleppo.writer.DestinationWriter {
        final int failAt;
        final boolean throwInstead;
        int attempts = 0;

        FailingWriter(int failAt, boolean throwInstead) {
            this.failAt = failAt;
            this.throwInstead = throwInstead;
        }

        @Override
        public boolean write(Object data) {
            attempts++;
            if (attempts == failAt) {
                if (throwInstead) {
                    throw new IllegalStateException("disk full");
                }
                return false;
            }
            return true;
        }

        @Override
        public boolean close() {
            return true;
        }

        @Override
        public boolean reset() {
            return true;
        }

        @Override
        public void activate() {
        }
    }

    private static io.github.xandoid.javapeppers.aleppo.destination.RecordDestination to(FailingWriter w) {
        var d = new io.github.xandoid.javapeppers.aleppo.destination.RecordDestination();
        d.initialize(w, null);
        return d;
    }

    /** Runs the connector and returns what it told its listener. */
    private static ConnectorFinished runAndListen(RecordConnector conn) {
        RecordingObserver observer = new RecordingObserver();
        conn.addConnectorListener(observer);
        conn.run();
        return (ConnectorFinished) observer.notifications().get(0).arg();
    }

    @Test
    void aFailedWriteStopsTheConnectorAndIsReportedAsAFailure() {
        FailingWriter writer = new FailingWriter(2, false);
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), to(writer));

        ConnectorFinished finished = runAndListen(conn);

        assertEquals(new ConnectorFinished(1, false), finished);
        assertEquals(2, writer.attempts, "stops at the failed record");
        assertTrue(conn.hasFailed());
        assertTrue(conn.getFailure().contains("record 2"), conn.getFailure());
    }

    @Test
    void aWriterThatThrowsIsReportedAsAFailure() {
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), to(new FailingWriter(2, true)));

        ConnectorFinished finished = runAndListen(conn);

        assertEquals(new ConnectorFinished(1, false), finished);
        assertTrue(conn.getFailure().contains("disk full"), conn.getFailure());
    }

    @Test
    void aProcessingStepThatThrowsIsReportedAsAFailure() {
        var out = CapturingWriter.destination();
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), out.destination());
        conn.addProcess(new FnProcessor(r -> {
            if (Integer.valueOf(2).equals(field(r, "N"))) {
                throw new IllegalArgumentException("bad value");
            }
            return r;
        }));

        ConnectorFinished finished = runAndListen(conn);

        assertEquals(new ConnectorFinished(1, false), finished);
        assertTrue(conn.getFailure().contains("bad value"), conn.getFailure());
    }

    @Test
    void aSourceThatThrowsIsReportedAsAFailure() {
        ListSource source = new ListSource(List.of(record("N", 1), record("N", 2))) {
            private int reads = 0;

            @Override
            public synchronized RecordCapsule getNextRecord() {
                if (++reads == 2) {
                    throw new IllegalStateException("connection reset");
                }
                return super.getNextRecord();
            }
        };
        RecordConnector conn = new RecordConnector();
        conn.initialize(source, CapturingWriter.destination().destination());

        ConnectorFinished finished = runAndListen(conn);

        assertEquals(new ConnectorFinished(1, false), finished);
        assertTrue(conn.getFailure().contains("connection reset"), conn.getFailure());
    }

    @Test
    void theFailureIsLoggedAsAnError() {
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), to(new FailingWriter(2, false)));

        try (io.github.xandoid.javapeppers.testsupport.LogCapture log =
                     io.github.xandoid.javapeppers.testsupport.LogCapture.of("RecordConnector")) {
            conn.run();
            assertEquals(1, log.errors().size(), log.errors().toString());
            assertTrue(log.errors().get(0).contains("stopped after 1 record"), log.errors().get(0));
        }
    }

    @Test
    void aSuccessfulRunHasNoFailure() {
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), CapturingWriter.destination().destination());

        assertEquals(new ConnectorFinished(3, true), runAndListen(conn));
        assertTrue(!conn.hasFailed() && conn.getFailure() == null);
    }

    @Test
    void theLauncherReportsAFailedWriteAsAFailedRun() {
        RecordConnector conn = new RecordConnector();
        conn.initialize(numbered(3), to(new FailingWriter(2, false)));

        assertTrue(!new io.github.xandoid.javapeppers.aleppo.process.ProcessLauncher()
                .process(new java.util.ArrayList<>(List.of(conn))));
    }
}
