package io.github.xandoid.javapeppers.sambal.util;

import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import io.github.xandoid.javapeppers.sambal.fields.TokenField;

import java.util.ArrayList;

/**
 * The base of process steps that add generated (Sambal) fields to each
 * record. Subclasses set up the fields (initializeFields).
 */
public abstract class SambalRecordProcessor extends RecordProcessor {

    public boolean doInitialization() {
        return initializeFields();
    }

    public RecordCapsule processRecord(RecordCapsule recin) {
        if (!initialized) {
            initialized = initializeFields();
        }

        for (TokenField field : fields) {
            recin.addDataCapsule(new DataCapsule(field.getName(), field.getNextValue()), false);
        }
        return recin;
    }

    public abstract boolean initializeFields();

    private boolean initialized = false;
    protected ArrayList<TokenField> fields = null;
}
