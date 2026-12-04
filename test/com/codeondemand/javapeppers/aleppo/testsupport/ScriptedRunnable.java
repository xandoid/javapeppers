package com.codeondemand.javapeppers.aleppo.testsupport;

import com.codeondemand.javapeppers.aleppo.action.AleppoRunnable;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

/**
 * An AleppoRunnable whose outcome on each run comes from a script the test
 * sets up front. AleppoProcess creates runnables by class name, so the script
 * is static; call {@link #script} at the start of each test.
 * <p>
 * Each script step is one of: a value to notify observers with (Boolean,
 * FlowResult, ...), or {@link #THROW} to fail without notifying, the way
 * ErrorRunnable does.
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
        setChanged();
        notifyObservers(step);
    }
}
