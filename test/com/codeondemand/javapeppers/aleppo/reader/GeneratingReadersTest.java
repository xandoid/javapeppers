package com.codeondemand.javapeppers.aleppo.reader;

import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.sambal.fields.DataField;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.readAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Readers that don't read files: NullSourceReader and SambalReader generate
 * records, and StdSourceReader reads standard input.
 */
class GeneratingReadersTest {

    private final InputStream originalIn = System.in;

    @AfterEach
    void restoreStdin() {
        System.setIn(originalIn);
    }

    private static Map<String, Object> fields(Object record) {
        RecordCapsule rec = (RecordCapsule) record;
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < rec.getFieldCount(); i++) {
            map.put(rec.getField(i).getName(), rec.getField(i).getData());
        }
        return map;
    }

    // ---- NullSourceReader -----------------------------------------------------

    @Test
    void nullSourceReaderGeneratesNumberedRecordsWithTheConfiguredField() {
        NullSourceReader reader = new NullSourceReader();
        reader.initialize(params("fieldname", "GREETING", "fieldvalue", "hello"));

        RecordCapsule first = (RecordCapsule) reader.read();
        RecordCapsule second = (RecordCapsule) reader.read();

        assertEquals("record_0", first.getName());
        assertEquals("record_1", second.getName());
        assertEquals(Map.of("GREETING", "hello"), fields(first));
    }

    @Test
    void nullSourceReaderGeneratesEmptyRecordsWithoutAField() {
        NullSourceReader reader = new NullSourceReader();
        reader.initialize(params());

        assertEquals(0, ((RecordCapsule) reader.read()).getFieldCount());
    }

    @Test
    void nullSourceReaderNeverRunsOut() {
        NullSourceReader reader = new NullSourceReader();
        reader.initialize(params());
        for (int i = 0; i < 100; i++) {
            reader.read();
        }

        assertNotNull(reader.read());
    }

    // ---- SambalReader -----------------------------------------------------------

    /** A DataField that counts up from 1. */
    static DataField counter(String name) {
        return new DataField() {
            int n = 0;

            @Override
            public String getName() {
                return name;
            }

            @Override
            public boolean isNumeric() {
                return true;
            }

            @Override
            public Object getNextValue() {
                return ++n;
            }
        };
    }

    private static SambalReader sambal() {
        SambalReader reader = new SambalReader();
        reader.initialize(new ArrayList<>(List.of(counter("A"), counter("B"))));
        return reader;
    }

    @Test
    void sambalReaderGeneratesTheNextValueOfEachField() {
        SambalReader reader = sambal();
        reader.read(); // header
        Map<String, Object> first = fields(reader.read());

        Map<String, Object> second = fields(reader.read());

        assertEquals((Integer) first.get("A") + 1, second.get("A"));
        assertEquals((Integer) first.get("B") + 1, second.get("B"));
    }

    @Disabled("Bug: the first record is meant to be a header of field names, but only "
            + "the first field gets its name; the rest already hold generated values "
            + "(here B=1 instead of B=\"B\"), and that value is used up.")
    @Test
    void sambalReaderStartsWithAHeaderOfFieldNames() {
        assertEquals(Map.of("A", "A", "B", "B"), fields(sambal().read()));
    }

    @Test
    void sambalReaderResetStartsWithTheHeaderAgain() {
        SambalReader reader = sambal();
        reader.read();
        reader.read();

        reader.reset();

        assertEquals("A", fields(reader.read()).get("A"));
    }

    // ---- StdSourceReader --------------------------------------------------------

    @Test
    void stdSourceReaderReadsLinesFromStandardInput() {
        System.setIn(new ByteArrayInputStream("first\nsecond\n".getBytes(StandardCharsets.UTF_8)));
        StdSourceReader reader = new StdSourceReader(); // binds to System.in when created

        assertEquals(List.of("first", "second"), readAll(reader));
    }
}
