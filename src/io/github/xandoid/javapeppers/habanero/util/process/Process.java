package io.github.xandoid.javapeppers.habanero.util.process;

import io.github.xandoid.javapeppers.habanero.util.event.ListenerList;
import org.apache.logging.log4j.LogManager;

import java.util.Properties;

/**
 * A task run on its own thread, which tells its ProcessListeners when it
 * finishes. Subclasses implement run and call fireProcessFinished.
 */
public abstract class Process implements Runnable {

    // ***********************************************************************
    // Constructors
    // ***********************************************************************
    public Process() {
    }

    // ***********************************************************************
    // Public methods and data
    // ***********************************************************************
    public boolean initialize(Properties p, String uid, String pwd) {
        logger.debug("Process.initialize is a nop method, just returning true.");
        return true;
    }

    // ***********************************************************************
    // Public methods and data
    // ***********************************************************************
    public boolean initialize(Properties p) {
        logger.debug("Process.initialize is a nop method, just returning true.");
        return true;
    }

    public boolean initialize(ProcessInfo p) {
        logger.debug("Process.initialize is a nop method, just returning true.");
        return true;
    }
    // ***********************************************************************
    // Completion listeners
    // ***********************************************************************

    /** Adds a listener to be told when this process finishes. */
    public void addProcessListener(ProcessListener listener) {
        listeners.add(listener);
    }

    public void removeProcessListener(ProcessListener listener) {
        listeners.remove(listener);
    }

    /** Subclasses call this when they finish, with a process-specific result. */
    protected void fireProcessFinished(Object result) {
        listeners.fire(l -> l.processFinished(this, result));
    }

    private final ListenerList<ProcessListener> listeners = new ListenerList<>();

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("Process");
}
