package io.github.xandoid.javapeppers.aleppo.testsupport;

import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

/** Small helpers for building and reading RecordCapsules in tests. */
public final class Records {

    private Records() {
    }

    /** Builds a record from alternating field names and values: record("N", 1, "NAME", "a"). */
    public static RecordCapsule record(Object... namesAndValues) {
        if (namesAndValues.length % 2 != 0) {
            throw new IllegalArgumentException("expected name/value pairs");
        }
        RecordCapsule rec = new RecordCapsule("record", null);
        for (int i = 0; i < namesAndValues.length; i += 2) {
            rec.addDataCapsule(new DataCapsule((String) namesAndValues[i], namesAndValues[i + 1]), false);
        }
        return rec;
    }

    /** The data of the named field, or null if the field is missing. */
    public static Object field(RecordCapsule rec, String name) {
        DataCapsule dc = rec.getField(name);
        return dc == null ? null : dc.getData();
    }
}
