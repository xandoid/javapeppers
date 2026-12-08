/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.aleppo.common.Configurable;
import java.util.Properties;
import java.util.TreeMap;

/**
 * This interface provides just simple functionality for outputting the value of
 * some Object to some destination target, which might be a queue, file,
 * database, bit bucket, etc.
 * <p>
 * The implementing class should maintain the state of the target. There is not
 * requirement that the target remain open between successive calls to the write
 * method, but if not, it will need to reopen the target each time a write is
 * requested.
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
