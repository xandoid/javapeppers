package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

/**
 * A builder that passes each record to the writer unchanged, for writers that
 * handle records themselves. It is also a convenient base class for builders
 * that need no initialization.
 *
 * @author gfa
 */
public class NullBuilder extends RecordBuilder {

    /**
     * Returns the record unchanged.
     *
     * @param r The record.
     * @return the same record.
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
