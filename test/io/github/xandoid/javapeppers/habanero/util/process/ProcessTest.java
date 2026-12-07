package io.github.xandoid.javapeppers.habanero.util.process;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessTest {

    /** A Process that reports the given result when run. */
    static class ReportingProcess extends Process {
        private final Object result;

        ReportingProcess(Object result) {
            this.result = result;
        }

        @Override
        public void run() {
            fireProcessFinished(result);
        }
    }

    @Test
    void listenersHearTheProcessAndItsResult() {
        ReportingProcess process = new ReportingProcess(42L);
        List<Object[]> heard = new ArrayList<>();
        process.addProcessListener((p, r) -> heard.add(new Object[]{p, r}));

        process.run();

        assertEquals(1, heard.size());
        assertSame(process, heard.get(0)[0]);
        assertEquals(42L, heard.get(0)[1]);
    }

    @Test
    void listenersAreToldInTheOrderTheyWereAdded() {
        ReportingProcess process = new ReportingProcess(null);
        List<String> order = new ArrayList<>();
        process.addProcessListener((p, r) -> order.add("first"));
        process.addProcessListener((p, r) -> order.add("second"));

        process.run();

        assertEquals(List.of("first", "second"), order);
    }

    @Test
    void aListenerAddedTwiceIsToldOnce() {
        ReportingProcess process = new ReportingProcess(null);
        List<String> heard = new ArrayList<>();
        ProcessListener listener = (p, r) -> heard.add("heard");
        process.addProcessListener(listener);
        process.addProcessListener(listener);

        process.run();

        assertEquals(1, heard.size());
    }

    @Test
    void aRemovedListenerIsNotTold() {
        ReportingProcess process = new ReportingProcess(null);
        List<String> heard = new ArrayList<>();
        ProcessListener listener = (p, r) -> heard.add("heard");
        process.addProcessListener(listener);
        process.removeProcessListener(listener);

        process.run();

        assertTrue(heard.isEmpty());
    }

    @Test
    void initializeMethodsAreNoOpsThatSucceed() {
        ReportingProcess process = new ReportingProcess(null);

        assertTrue(process.initialize(new java.util.Properties()));
        assertTrue(process.initialize(new java.util.Properties(), "uid", "pwd"));
        assertTrue(process.initialize(new ProcessInfo()));
    }
}
