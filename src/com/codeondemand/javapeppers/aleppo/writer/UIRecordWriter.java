/**
 *
 */
package com.codeondemand.javapeppers.aleppo.writer;

import com.codeondemand.javapeppers.aleppo.common.Settings;
import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;

public abstract class UIRecordWriter extends DestinationWriter {

    public abstract boolean initialize(RecordCapsule rc);

    /** Takes no settings in a dataflow config; any it needs come from the properties file. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
