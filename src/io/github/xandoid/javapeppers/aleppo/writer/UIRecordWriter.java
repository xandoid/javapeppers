package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

/**
 * The base of writers that show records in a user interface (see UIDisplay).
 * It takes a record layout instead of settings.
 */
public abstract class UIRecordWriter extends DestinationWriter {

    public abstract boolean initialize(RecordCapsule rc);

    /** Takes no settings in a dataflow config; any it needs come from the properties file. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
