package io.github.xandoid.javapeppers.aleppo.reader;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.sambal.fields.DataField;

import java.util.ArrayList;

/**
 * Generates test records with the Sambal framework: each read makes a record
 * with a field for each of its DataFields, holding that field's next value.
 */
public class SambalReader extends SourceReader {

    public boolean initialize(ArrayList<DataField> f) {
        boolean retval = false;
        if (f != null) {
            fieldSpecs = f;
            retval = true;
        }
        return retval;
    }

    public boolean close() {
        return true;
    }

    public RecordCapsule read() {
        RecordCapsule retval = new RecordCapsule("record", "record");
        for (DataField fieldSpec : fieldSpecs) {
            if (fieldSpec instanceof DataField) {
                if (firstread) {
                    retval.addDataCapsule(new DataCapsule(fieldSpec.getName(), fieldSpec.getName()), false);
                } else {
                    retval.addDataCapsule(new DataCapsule(fieldSpec.getName(), fieldSpec.getNextValue()), false);
                }
            }
        }
        // The header covers every field, so it's done only after the loop.
        firstread = false;
        return retval;
    }

    public boolean reset() {
        firstread = true;
        return true;
    }

    @Override
    public boolean doInitialization() {
        return false;
    }


    private ArrayList<DataField> fieldSpecs = null;
    private boolean firstread = true;

    /** Takes no settings in a dataflow config (a UI reader takes a record layout instead). */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
