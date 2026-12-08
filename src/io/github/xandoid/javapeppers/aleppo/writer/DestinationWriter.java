package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.aleppo.common.Configurable;
import java.util.Properties;
import java.util.TreeMap;

/**
 * A DestinationWriter writes each formatted record to some target: a file, a
 * queue, a database, a service, the bit bucket.
 * <p>
 * The implementing class maintains the state of the target. There is no
 * requirement that the target stay open between successive calls to write, but
 * if it doesn't, it must reopen the target for each write.
 *
 * @author gfa
 */
public abstract class DestinationWriter implements Configurable {

    /**
     * This method should implement whatever tasks need to be done to terminate
     * the destination, such as flushing and closing a file, closing a database
     * connection, etc.
     *
     * @return true if successful, otherwise false.
     */
    public abstract boolean close();

    /**
     * This method should return the destination to its state when it was first
     * opened. For instance, a file might be closed and then reopened, etc.
     *
     * @return true if successful
     */
    public abstract boolean reset();

    /**
     * This method should implement a write to the destination and output the
     * complete contents of the incoming data.
     *
     * @param data An object that is meaningful to the implementing class and
     *             contains the data to be written.
     * @return true if successful otherwise false.
     */
    public abstract boolean write(Object data);

    public abstract void activate();

    /**
     * @return why the writer couldn't open its output ("the folder out
     * doesn't exist"), or null if it could, or hasn't tried
     */
    public String getOpenFailure() {
        return openFailure;
    }

    /** Records why {@code file} couldn't be opened, in words a config's author can act on. */
    protected void openFailed(java.io.File file, java.io.IOException e) {
        java.io.File parent = file.getAbsoluteFile().getParentFile();
        if (parent != null && !parent.exists()) {
            openFailure = "the folder " + parent + " doesn't exist";
        } else if (file.isDirectory()) {
            openFailure = file + " is a folder, not a file";
        } else if (parent != null && !parent.canWrite()) {
            openFailure = "the folder " + parent + " can't be written to";
        } else {
            openFailure = file + ": " + e.getMessage();
        }
    }

    private String openFailure;


    public void setProperties(Properties props) {
        this.props = props;
    }

    public Properties getProperties() {
        return this.props;
    }

    public TreeMap<String, Object> getPmap() {
        return pmap;
    }

    public void setPmap(TreeMap<String, Object> pmap) {
        this.pmap = pmap;
    }

    protected Properties props = null;
    protected TreeMap<String, Object> pmap = null;
}
