package io.github.xandoid.javapeppers.aleppo.action;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.flowcontrol.FlowResult;
import io.github.xandoid.javapeppers.habanero.util.event.ListenerList;

import java.util.TreeMap;

/**
 * An AleppoRunnable is a Runnable with some context: pmap holds the settings
 * from the element of the dataflow config that named it, and processData is
 * the RecordCapsule passing through the flow, which carries the connector's
 * Properties as metadata (the larger context of the process being run).
 *
 * @author Gary Anderson
 */
public abstract class AleppoRunnable implements Runnable {

    /**
     * Implementing classes should call one of the reportOutcome methods
     * before exiting the run method. If no outcome is reported (for instance
     * because run throws), the AleppoProcess running it treats the run as
     * unsuccessful.
     */
    public abstract void run();

    /**
     * Sets the process data: a RecordCapsule, which should carry a Properties
     * object as metadata.
     *
     * @param data A RecordCapsule with the properties as metadata.
     */
    public void setProcessData(RecordCapsule data) {
        processData = data;
    }

    public void setParameters(TreeMap<String, Object> map) {
        pmap = map;
    }

    /** Adds a listener to be told the outcome of each run. */
    public void addRunnableListener(RunnableListener listener) {
        listeners.add(listener);
    }

    public void removeRunnableListener(RunnableListener listener) {
        listeners.remove(listener);
    }

    /** Reports a plain success or failure to the listeners. */
    protected void reportOutcome(boolean success) {
        listeners.fire(l -> l.runnableFinished(this, success, null));
    }

    /**
     * Reports a flow-control result to the listeners. The run counts as a
     * success only if the result's process_result is true.
     */
    protected void reportOutcome(FlowResult result) {
        boolean success = result != null && Boolean.TRUE.equals(result.getProcess_result());
        listeners.fire(l -> l.runnableFinished(this, success, result));
    }

    protected RecordCapsule processData = null;
    protected TreeMap<String, Object> pmap = null;

    private final ListenerList<RunnableListener> listeners = new ListenerList<>();
}
