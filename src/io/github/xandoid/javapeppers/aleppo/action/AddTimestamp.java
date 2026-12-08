package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

import java.sql.Timestamp;
import java.util.GregorianCalendar;

/**
 * Adds the current time to each record, as a field named by the ts_label setting
 * ("timestamp" by default).
 */
public class AddTimestamp extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        if (!initialized) {
            initialized = doInitialization();
        }
        Timestamp ts = new Timestamp(new GregorianCalendar().getTimeInMillis());
        input.addDataCapsule(new DataCapsule(label, ts.toString()), false);
        return input;
    }

    @Override
    public boolean doInitialization() {
        if (pmap.containsKey("ts_label")) {
            label = (String) pmap.get("ts_label");
        }
        return true;
    }

    private String label = "timestamp";
    private boolean initialized = false;


    public void done() {
        initialized = false;
    }

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("ts_label", "the name of the timestamp field"));
    }
}
