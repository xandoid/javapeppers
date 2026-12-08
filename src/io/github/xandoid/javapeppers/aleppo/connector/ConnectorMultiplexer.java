package io.github.xandoid.javapeppers.aleppo.connector;

import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import io.github.xandoid.javapeppers.aleppo.destination.RecordDestination;
import io.github.xandoid.javapeppers.aleppo.source.RecordSource;
import io.github.xandoid.javapeppers.habanero.util.event.ListenerList;
import org.apache.logging.log4j.LogManager;

import java.util.Vector;

/**
 * Runs several {@link RecordConnector}s together: it creates one for each
 * source and destination pairing given to {@code initialize} (each source with
 * its own destination, several sources into one destination, or one source
 * out to several destinations), starts each on its own thread, and tells its
 * {@link MultiplexListener}s once every one has finished.
 * <p>
 * It isn't a connector itself, so a dataflow config can't name it; it is for
 * Java code that builds flows. (Called MultiplexConnector before 2.0.)
 */
public class ConnectorMultiplexer implements ConnectorListener {

    /** Adds a listener to be told once every connector has finished. */
    public void addListener(MultiplexListener listener) {
        listeners.add(listener);
    }

    public void removeListener(MultiplexListener listener) {
        listeners.remove(listener);
    }

    public boolean initialize(RecordSource[] srcs, RecordDestination[] dsts, RecordProcessor[] filts) {

        boolean retval = true;

        // Sources and destinations are paired by position, so the counts
        // must match. Run nothing (and so notify nothing) if they don't.
        if (srcs.length != dsts.length) {
            logger.error("Each source needs its own destination, but got " + srcs.length
                    + " sources and " + dsts.length + " destinations; nothing was started.");
            return false;
        }

        for (int i = 0; i < srcs.length; i++) {
            RecordConnector s2d = createNewConnector();
            retval = retval && s2d.initialize(srcs[i], dsts[i], filts);
            Thread t = new Thread(s2d);
            t.start();
        }

        initialized();
        return retval;

    }

    public boolean initialize(RecordSource[] srcs, RecordDestination dst, RecordProcessor[] filt) {

        boolean retval = true;

        for (RecordSource src : srcs) {
            RecordConnector s2d = createNewConnector();
            retval = retval && s2d.initialize(src, dst, filt);
            Thread t = new Thread(s2d);
            t.start();
        }
        initialized();
        return retval;

    }

    public boolean initialize(RecordSource src, RecordDestination[] dsts, RecordProcessor[] filt) {

        boolean retval = true;
        RecordConnector s2d = createNewConnector();
        retval = retval && s2d.initialize(src, dsts[0], filt);
        for (int i = 1; i < dsts.length; i++) {
            retval = retval && s2d.addDestination(dsts[i]);
        }
        Thread t = new Thread(s2d);
        t.start();
        initialized();
        return retval;
    }

    private RecordConnector createNewConnector() {
        RecordConnector retval = new RecordConnector();
        connectors.add(retval);
        retval.setMode(mode);
        retval.setDoHeader(doHeader);
        retval.addConnectorListener(this);
        incrementActiveSrcCount();
        return retval;
    }

    public boolean setDoHeader(boolean value) {
        boolean retval = true;
        doHeader = value;
        for (int i = 0; i < connectors.size(); i++) {
            retval = retval && connectors.elementAt(i).setDoHeader(value);
        }
        return retval;
    }

    /**
     * Marks setup as complete. The connectors are already running by now, and
     * may all have finished; if so, tell the listeners here, since
     * connectorFinished() held back while setup was still in progress.
     * Synchronized with connectorFinished(), so exactly one of the two sends
     * the notification.
     */
    public synchronized void initialized() {
        initialized = true;
        if (activesrccount < 1) {
            listeners.fire(l -> l.allConnectorsFinished(this));
        }
    }

    public synchronized void incrementActiveSrcCount() {
        activesrccount++;
    }

    public synchronized void decrementActiveSrcCount() {
        activesrccount--;
    }

    public boolean setMode(int m) {
        boolean retval = false;
        if (m >= RecordConnector.CONNECT_MODE_MIN && m <= RecordConnector.CONNECT_MODE_MAX) {
            mode = m;
            logger.debug(this.toString() + AleppoMessages.getString("ConnectorMultiplexer.0") + mode); //$NON-NLS-1$
            retval = true;
        }
        return retval;
    }

    public synchronized void connectorFinished(RecordConnector connector, long delivered, boolean succeeded) {

        logger.debug(AleppoMessages.getString("ConnectorMultiplexer.1") + connector + AleppoMessages.getString("ConnectorMultiplexer.2") //$NON-NLS-1$ //$NON-NLS-2$
                + delivered);
        decrementActiveSrcCount();
        // While setup is still in progress, initialized() sends the
        // notification instead (see there).
        if (activesrccount < 1 && initialized) {
            listeners.fire(l -> l.allConnectorsFinished(this));
        }
    }

    private final ListenerList<MultiplexListener> listeners = new ListenerList<>();
    private boolean initialized = false;
    private int mode = RecordConnector.CONNECT_MODE_DUPLICATE;
    private int activesrccount = 0;
    private boolean doHeader = false;
    private Vector<RecordConnector> connectors = new Vector<>();
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("ConnectorMultiplexer");

}
