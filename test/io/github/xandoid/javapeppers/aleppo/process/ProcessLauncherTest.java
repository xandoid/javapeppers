package io.github.xandoid.javapeppers.aleppo.process;

import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.aleppo.testsupport.CapturingWriter;
import io.github.xandoid.javapeppers.aleppo.testsupport.ListSource;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessLauncherTest {

    private static RecordConnector connector(int records, CapturingWriter.Wired out) {
        RecordConnector conn = new RecordConnector();
        conn.initialize(new ListSource(IntStream.rangeClosed(1, records)
                .mapToObj(n -> record("N", n)).toList()), out.destination());
        return conn;
    }

    @Test
    void runsEveryConnectorToCompletionBeforeReturning() {
        List<CapturingWriter.Wired> outs = List.of(
                CapturingWriter.destination(),
                CapturingWriter.destination(),
                CapturingWriter.destination());
        ArrayList<RecordConnector> connectors = new ArrayList<>();
        for (int i = 0; i < outs.size(); i++) {
            connectors.add(connector(10 * (i + 1), outs.get(i)));
        }

        assertTrue(new ProcessLauncher().process(connectors));

        assertEquals(10, outs.get(0).writer().records().size());
        assertEquals(20, outs.get(1).writer().records().size());
        assertEquals(30, outs.get(2).writer().records().size());
    }

    @Test
    void returnsFalseForNoConnectors() {
        assertFalse(new ProcessLauncher().process(null));
    }

    @Test
    void reportsFailureWhenAConnectorMissesMinRows() {
        RecordConnector conn = connector(3, CapturingWriter.destination());
        conn.setMinRows(10);
        ArrayList<RecordConnector> connectors = new ArrayList<>(List.of(conn));

        assertFalse(new ProcessLauncher().process(connectors));
    }

    @Test
    void oneFailingConnectorFailsTheWholeRunButTheOthersStillComplete() {
        var ok = CapturingWriter.destination();
        RecordConnector failing = connector(3, CapturingWriter.destination());
        failing.setMinRows(10);
        ArrayList<RecordConnector> connectors = new ArrayList<>(List.of(connector(5, ok), failing));

        assertFalse(new ProcessLauncher().process(connectors));
        assertEquals(5, ok.writer().records().size());
    }

    @Test
    void aLauncherCanSucceedAfterAnEarlierFailedRun() {
        ProcessLauncher launcher = new ProcessLauncher();
        RecordConnector failing = connector(3, CapturingWriter.destination());
        failing.setMinRows(10);
        launcher.process(new ArrayList<>(List.of(failing)));

        assertTrue(launcher.process(new ArrayList<>(List.of(connector(3, CapturingWriter.destination())))));
    }
}
