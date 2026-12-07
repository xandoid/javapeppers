package io.github.xandoid.javapeppers.habanero.util.process;

import io.github.xandoid.javapeppers.habanero.util.event.ListenerList;
import org.apache.logging.log4j.LogManager;

import java.util.Properties;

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


/*	public void run() {
		setChanged();
		logger.debug( "Notifying "+ this.countObservers() + " Observer(s)");
		synchronized(this ){
			logger.debug("Process is a nop class, just notifying and quitting.");
			try {
				Thread.sleep(1500);
			} catch (InterruptedException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
			notifyObservers();
		}
	}*/

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("Process");
}
