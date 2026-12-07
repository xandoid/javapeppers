package io.github.xandoid.javapeppers.aleppo.flowcontrol;

import io.github.xandoid.javapeppers.aleppo.action.AleppoRunnable;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.testsupport.ScriptedRunnable;
import org.junit.jupiter.api.Test;

import java.util.TreeMap;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * FlowCtrlNode is an AleppoProcess for flow-control steps: it only listens for
 * FlowResult notifications and ignores anything else.
 */
class FlowCtrlNodeTest {

    private static FlowCtrlNode nodeRunning(Class<? extends AleppoRunnable> runnable) {
        FlowCtrlNode node = new FlowCtrlNode();
        TreeMap<String, Object> config = new TreeMap<>();
        config.put(AleppoConstants.ALEPPO_CLASS_RUNNABLE_KEY, runnable.getName());
        node.initialize(config);
        return node;
    }

    private static FlowResult flowResult(boolean ok) {
        FlowResult result = new FlowResult();
        result.setProcess_result(ok);
        return result;
    }

    @Test
    void passesTheRecordOnASuccessfulFlowResult() {
        ScriptedRunnable.script(flowResult(true));

        assertEquals(1, field(nodeRunning(ScriptedRunnable.class).processRecord(record("N", 1)), "N"));
    }

    @Test
    void dropsTheRecordOnAFailedFlowResult() {
        ScriptedRunnable.script(flowResult(false));

        assertNull(nodeRunning(ScriptedRunnable.class).processRecord(record("N", 1)));
    }

    @Test
    void ignoresPlainBooleanNotifications() {
        // Unlike AleppoProcess, a bare Boolean is not treated as an outcome.
        ScriptedRunnable.script(true);

        assertNull(nodeRunning(ScriptedRunnable.class).processRecord(record("N", 1)));
    }

    @Test
    void flowProcessCheckWithoutPropertiesNotifiesFailure() {
        // No database properties on the record, so the check can't run; it
        // must still notify (with a failed FlowResult) rather than go silent.
        assertNull(nodeRunning(FlowProcessCheck.class).processRecord(record("FLOW_ID", 1, "CFG_ID", 1)));
    }
}
