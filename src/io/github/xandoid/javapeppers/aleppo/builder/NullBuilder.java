/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

/**
 * This is effectively a no-op.  Although it does provide an implementation
 * for the doInitialization method for extenders which do not need to do
 * any initialization.
 *
 * @author gfa
 */
public class NullBuilder extends RecordBuilder {

    /**
     * Dumps out the contents of the RecordCapsule data in a concatenated form.
     *
     * @param r The RecordCapsule object containing the data;
     * @return The incoming RecordCapsule
     */
    public Object buildRecord(RecordCapsule r) {
        return r;
    }

    public Object buildHeader(RecordCapsule r) {

        return new String("");
    }

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
