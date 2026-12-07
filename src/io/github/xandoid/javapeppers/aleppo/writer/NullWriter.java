/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.aleppo.common.Settings;

/**
 * The NullWriter is a one-way trip to the bit bucket, but always indicates
 * success at the task.
 *
 * @author gfa
 */
public class NullWriter extends DestinationWriter {

    public boolean close() {
        return true;
    }

    public boolean reset() {
        return close();
    }

    public boolean write(Object record) {
        return true;
    }

    @Override
    public void activate() {
        // TODO Auto-generated method stub

    }

    /** Takes no settings in a dataflow config; any it needs come from the properties file. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
