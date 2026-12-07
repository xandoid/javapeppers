package io.github.xandoid.javapeppers.aleppo.testsupport;

import io.github.xandoid.javapeppers.aleppo.action.AleppoRunnable;
import io.github.xandoid.javapeppers.aleppo.flowcontrol.FlowResult;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

/**
 * An AleppoRunnable whose outcome on each run comes from a script the test
 * sets up front. AleppoProcess creates runnables by class name, so the script
 * is static; call {@link #script} at the start of each test.
 * <p>
 * Each script step is one of: a Boolean or FlowResult outcome to report, or
 * {@link #THROW} to fail without reporting, the way ErrorRunnable does.
 */
public class ScriptedRunnable extends AleppoRunnable {

    public static final Object THROW = new Object() {
        @Override
        public String toString() {
            return "THROW";
        }
    };

    private static final Deque<Object> steps = new ArrayDeque<>();

    public static synchronized void script(Object... outcomes) {
        steps.clear();
        steps.addAll(List.of(outcomes));
    }

    private static synchronized Object nextStep() {
        if (steps.isEmpty()) {
            throw new IllegalStateException("ScriptedRunnable ran more times than scripted");
        }
        return steps.pollFirst();
    }

    @Override
    public void run() {
        Object step = nextStep();
        if (step == THROW) {
            throw new IllegalStateException("scripted failure");
        }
        if (step instanceof FlowResult result) {
            reportOutcome(result);
        } else {
            reportOutcome((Boolean) step);
        }
    }
}
