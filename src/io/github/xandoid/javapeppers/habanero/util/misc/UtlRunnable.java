// --------------------------------------------------------------------------
//                
// --------------------------------------------------------------------------
package io.github.xandoid.javapeppers.habanero.util.misc;

import io.github.xandoid.javapeppers.habanero.util.event.ListenerList;


/**
 * This is a simple wrapper class which allows a Runnable object to notify
 * listeners, for example when it is done.  Note that this class does not
 * decide when to notify; subclasses call {@link #fireEvent()}.
 * <p>
 * It is not intended that this Object provide any useful functionality.
 * You should subclass it to provide useful behavior.
 *
 * @author gfa
 * @version 1.0
 */

public class UtlRunnable implements Runnable {

    /** Told when the runnable signals an event (see {@link UtlRunnable#fireEvent()}). */
    @FunctionalInterface
    public interface Listener {
        void runnableEvent(UtlRunnable source);
    }

    //***********************************************************************
    // Constructors
    //***********************************************************************
    public UtlRunnable() {
    }

    //***********************************************************************
    // Public methods and data
    //***********************************************************************
    public void run() {
        //TO-DO: nothing
    }


    public Thread getThread() {
        return myThread;
    }

    //***********************************************************************
    // Protected methods and data
    //***********************************************************************
    protected Thread myThread = null;

    //***********************************************************************
    // Listeners
    //***********************************************************************
    public void addListener(Listener listener) {
        listeners.add(listener);
    }

    public void removeListener(Listener listener) {
        listeners.remove(listener);
    }

    protected void fireEvent() {
        listeners.fire(l -> l.runnableEvent(this));
    }

    private final ListenerList<Listener> listeners = new ListenerList<>();

    //***********************************************************************
    // Private data and methods
    //***********************************************************************

}








