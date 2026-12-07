package io.github.xandoid.javapeppers.aleppo.action;

import io.github.xandoid.javapeppers.aleppo.flowcontrol.FlowResult;

/**
 * Told the outcome of an AleppoRunnable's run.
 */
@FunctionalInterface
public interface RunnableListener {

    /**
     * @param runnable   the runnable that finished
     * @param success    whether the run succeeded
     * @param flowResult the detailed result, for flow-control steps that
     *                   report one; null for a plain success/failure
     */
    void runnableFinished(AleppoRunnable runnable, boolean success, FlowResult flowResult);
}
