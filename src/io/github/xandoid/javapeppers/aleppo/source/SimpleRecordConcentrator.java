package io.github.xandoid.javapeppers.aleppo.source;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

import java.util.Properties;

/**
 * A concentrator that adds up the numeric (Integer, Double and Float) non-key
 * fields of the records that share a key: each record it returns is the first
 * record of a run with the same key, with those fields holding the run's
 * totals. Other fields keep the first record's values.
 */
public class SimpleRecordConcentrator extends SourceConcentrator {

    /**
     * Adds a record to the running totals, or starts new totals from it when
     * its key differs from theirs. (Totals used to be set on the record rather
     * than its fields, so they were lost; and they were never started over, so
     * every key's records would have been added together.)
     */
    @Override
    public RecordCapsule accumulateRecord(RecordCapsule newrec, RecordCapsule oldrec) {
        if (totals == null || !checkKeys(newrec, totals)) {
            totals = createNewRecord(newrec);
            return null;
        }
        for (int n = 0; n < totals.getFieldCount(); n++) {
            String name = totals.getField(n).getName();
            if (totals.isKey(name)) {
                continue;
            }
            Object o1 = totals.getField(name).getData();
            Object o2 = newrec.getField(name) == null ? null : newrec.getField(name).getData();
            if (o1 != null && o2 != null && o2.getClass() == o1.getClass()) {
                Object sum = null;
                if (o1 instanceof Integer i1) {
                    sum = i1 + (Integer) o2;
                } else if (o1 instanceof Double d1) {
                    sum = d1 + (Double) o2;
                } else if (o1 instanceof Float f1) {
                    sum = f1 + (Float) o2;
                }
                if (sum != null) {
                    totals.getField(name).setData(sum);
                }
            }
        }
        return null;
    }

    @Override
    public RecordCapsule buildHeaderObject(RecordCapsule headerRecord) {
        return headerRecord;
    }

    /** @return the totals for the run ending with {@code currentRecord} (it used to return that record as read) */
    @Override
    public RecordCapsule buildRecord(RecordCapsule currentRecord) {
        return totals != null && currentRecord != null && checkKeys(currentRecord, totals) ? totals : currentRecord;
    }

    private static RecordCapsule createNewRecord(RecordCapsule rec) {
        RecordCapsule retval = new RecordCapsule(rec.getName(), null);
        for (int n = 0; n < rec.getFieldCount(); n++) {
            retval.addDataCapsule(rec.getField(n).cloneDC(), rec.isKey(rec.getField(n).getName()));
        }
        return retval;
    }

    public void setProperties(Properties props) {
        this.props = props;
    }

    protected Properties props = null;

    /** The totals of the current run of records with the same key. */
    private RecordCapsule totals = null;

}
