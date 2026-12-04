package com.codeondemand.javapeppers.aleppo.action;

import com.codeondemand.javapeppers.aleppo.common.AleppoConstants;
import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.aleppo.flowcontrol.FlowResult;
import com.codeondemand.javapeppers.aleppo.testsupport.ScriptedRunnable;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.TreeMap;

import static com.codeondemand.javapeppers.aleppo.testsupport.Records.field;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * AleppoProcess runs an AleppoRunnable for each record and learns the outcome
 * by observing it: the record passes through only if the runnable reported
 * success.
 */
class AleppoProcessTest {

    static AleppoProcess processRunning(Class<? extends AleppoRunnable> runnable) {
        AleppoProcess process = new AleppoProcess();
        TreeMap<String, Object> config = new TreeMap<>();
        config.put(AleppoConstants.ALEPPO_CLASS_RUNNABLE_KEY, runnable.getName());
        process.initialize(config);
        return process;
    }

    static FlowResult flowResult(boolean ok) {
        FlowResult result = new FlowResult();
        result.setProcess_result(ok);
        return result;
    }

    @Test
    void recordPassesThroughWhenTheRunnableReportsTrue() {
        ScriptedRunnable.script(true);
        AleppoProcess process = processRunning(ScriptedRunnable.class);
        RecordCapsule in = record("N", 1);

        RecordCapsule out = process.processRecord(in);

        assertSame(in, out);
        assertEquals(true, field(out, "Process Result for " + ScriptedRunnable.class.getName() + " : "));
    }

    @Test
    void recordIsDroppedWhenTheRunnableReportsFalse() {
        ScriptedRunnable.script(false);

        assertNull(processRunning(ScriptedRunnable.class).processRecord(record("N", 1)));
    }

    @Test
    void flowResultNotificationsAreUnderstoodToo() {
        ScriptedRunnable.script(flowResult(true), flowResult(false));
        AleppoProcess process = processRunning(ScriptedRunnable.class);

        assertEquals(1, field(process.processRecord(record("N", 1)), "N"));
        assertNull(process.processRecord(record("N", 2)));
    }

    @Test
    void recordIsDroppedWhenTheRunnableThrowsBeforeEverSucceeding() {
        assertNull(processRunning(ErrorRunnable.class).processRecord(record("N", 1)));
    }

    @Test
    void nullRunnableAlwaysSucceeds() {
        AleppoProcess process = processRunning(NullRunnable.class);

        assertEquals(1, field(process.processRecord(record("N", 1)), "N"));
        assertEquals(2, field(process.processRecord(record("N", 2)), "N"));
    }

    @Disabled("Bug: the result is sticky. A runnable that throws never notifies, so "
            + "process_result keeps the previous record's value and a failed run is "
            + "treated as a success.")
    @Test
    void aRunnableThatThrowsAfterASuccessStillDropsTheRecord() {
        ScriptedRunnable.script(true, ScriptedRunnable.THROW);
        AleppoProcess process = processRunning(ScriptedRunnable.class);

        process.processRecord(record("N", 1));

        assertNull(process.processRecord(record("N", 2)));
    }
}
