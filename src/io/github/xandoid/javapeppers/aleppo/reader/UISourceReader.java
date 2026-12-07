/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.reader;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

public abstract class UISourceReader extends SourceReader {

    public abstract boolean initialize(RecordCapsule rc);

    public boolean close() {
        return false;
    }

    public Object read() {
        return null;
    }

    public boolean reset() {
        return false;
    }

    /** Takes no settings in a dataflow config (a UI reader takes a record layout instead). */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
