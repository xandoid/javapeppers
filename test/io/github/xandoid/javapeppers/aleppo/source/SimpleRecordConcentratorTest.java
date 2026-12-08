package io.github.xandoid.javapeppers.aleppo.source;

import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** SimpleRecordConcentrator totals the numeric fields of each run of records with the same key. */
class SimpleRecordConcentratorTest {

    /** A source that returns the given records, in order. */
    private static RecordSource source(RecordCapsule... records) {
        Deque<RecordCapsule> queue = new ArrayDeque<>(List.of(records));
        return new RecordSource() {
            @Override
            public RecordCapsule getNextRecord() {
                return queue.poll();
            }
        };
    }

    private static RecordCapsule sale(String store, int units, double amount) {
        RecordCapsule r = new RecordCapsule("sale", null);
        r.addDataCapsule(new DataCapsule("STORE", store), true);
        r.addDataCapsule(new DataCapsule("UNITS", units), false);
        r.addDataCapsule(new DataCapsule("AMOUNT", amount), false);
        r.addDataCapsule(new DataCapsule("NOTE", "first of " + store), false);
        return r;
    }

    private static List<String> drain(SimpleRecordConcentrator c) {
        List<String> out = new ArrayList<>();
        RecordCapsule r;
        while ((r = c.getNextRecord()) != null) {
            out.add(r.getField("STORE").getData() + " " + r.getField("UNITS").getData() + " " + r.getField("AMOUNT").getData());
        }
        return out;
    }

    @Test
    void eachKeysRecordsAreAddedUp() {
        SimpleRecordConcentrator c = new SimpleRecordConcentrator();
        c.setSource(source(sale("A", 1, 1.5), sale("A", 2, 2.5), sale("B", 5, 10.0), sale("C", 1, 1.0), sale("C", 3, 3.0)));

        // The totals used to be lost (set on the record, not its fields), and
        // weren't started over for each key.
        assertEquals(List.of("A 3 4.0", "B 5 10.0", "C 4 4.0"), drain(c));
    }

    @Test
    void otherFieldsKeepTheFirstRecordsValues() {
        SimpleRecordConcentrator c = new SimpleRecordConcentrator();
        RecordCapsule first = sale("A", 1, 1.0);
        c.setSource(source(first, sale("A", 2, 2.0)));

        RecordCapsule total = c.getNextRecord();

        assertEquals("first of A", total.getField("NOTE").getData());
        assertEquals(1, first.getField("UNITS").getData(), "the records read aren't changed");
        assertNull(c.getNextRecord());
    }
}
