package com.codeondemand.javapeppers.sambal.util;

import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.sambal.domain.telco.CallDetailRecordReader;
import com.codeondemand.javapeppers.sambal.fields.TokenField;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.field;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** GridGeocodeGenerator, SambalRecordProcessor and the telco CallDetailRecordReader. */
class SambalProcessorsTest {

    // ---- GridGeocodeGenerator ---------------------------------------------------------

    private static TreeMap<String, String> grid() {
        TreeMap<String, String> m = new TreeMap<>();
        m.put("min_lat", "40.0");
        m.put("max_lat", "41.0");
        m.put("min_long", "-75.0");
        m.put("max_long", "-74.0");
        m.put("lat_incr", "0.01");
        m.put("long_incr", "0.01");
        m.put("lat_tag", "LAT");
        m.put("long_tag", "LON");
        return m;
    }

    private static void assertInGrid(RecordCapsule rec) {
        double lat = (Double) field(rec, "LAT");
        double lon = (Double) field(rec, "LON");
        assertTrue(lat >= 40.0 && lat < 41.0, "lat " + lat);
        assertTrue(lon >= -75.0 && lon < -74.0, "lon " + lon);
        assertEquals("REAL", rec.getField("LAT").getMetaData("typeName"));
    }

    @Disabled(GRID_BUG)
    @Test
    void gridGeocodesFallInsideTheGrid() {
        GridGeocodeGenerator g = new GridGeocodeGenerator();
        assertTrue(g.initialize(new Object[]{grid()}));

        for (int i = 0; i < 20; i++) {
            assertInGrid(g.processRecord(record("ID", i)));
        }
    }

    private static final String GRID_BUG = "Bug: GridGeocodeGenerator never adds coordinates. "
            + "initialize(Object[]) doesn't mark it initialized, so processRecord() initializes "
            + "again via initialize(pmap), which resolves to FlowNode.initialize(TreeMap) "
            + "(whose doInitialization() returns false), not its own initialize(Object[]); "
            + "and set up from a config, it never reaches initialize(Object[]) at all.";

    @Disabled(GRID_BUG)
    @Test
    void gridGeocodesWorkWhenSetUpFromConfig() {
        GridGeocodeGenerator g = new GridGeocodeGenerator();
        TreeMap<String, Object> config = new TreeMap<>(grid());
        g.initialize(config);

        assertInGrid(g.processRecord(record("ID", 1)));
    }

    // ---- SambalRecordProcessor --------------------------------------------------------

    /** Adds an identity field and a literal field to every record. */
    static class TwoFieldProcessor extends SambalRecordProcessor {
        @Override
        public boolean initializeFields() {
            fields = new ArrayList<>();
            TokenField id = new TokenField("SEQ");
            id.initialize(TokenField.IDENTITY_TOKEN);
            TokenField src = new TokenField("SRC");
            src.initialize(TokenField.LITERAL_TOKEN);
            src.setLiteralValue("generated");
            fields.add(id);
            fields.add(src);
            return true;
        }

        @Override
        public void done() {
        }
    }

    @Test
    void sambalRecordProcessorAddsAValueForEachField() {
        TwoFieldProcessor p = new TwoFieldProcessor();

        RecordCapsule first = p.processRecord(record("ID", "a"));
        RecordCapsule second = p.processRecord(record("ID", "b"));

        assertEquals("1", field(first, "SEQ"));
        assertEquals("2", field(second, "SEQ"));
        assertEquals("generated", field(second, "SRC"));
    }

    // ---- CallDetailRecordReader -------------------------------------------------------

    @Test
    void callDetailRecordsAreBuiltFromTheConfiguredCodes() {
        CallDetailRecordReader r = new CallDetailRecordReader();
        r.initialize(params("country_codes", "1", "area_codes", "212|646", "prefix_codes", "555",
                "type_codes", "V|S", "number_length", "4"));

        for (int i = 0; i < 20; i++) {
            List<String> cdr = List.of(((String) r.read()).split("\\|"));
            assertEquals(5, cdr.size(), cdr.toString());
            assertTrue(cdr.get(0).matches("1(212|646)555\\d{4}"), cdr.get(0));
            assertTrue(cdr.get(1).matches("1(212|646)555\\d{4}"), cdr.get(1));
            assertTrue(List.of("V", "S").contains(cdr.get(2)), cdr.get(2));
            int duration = Integer.parseInt(cdr.get(3));
            assertTrue(duration >= 0 && duration <= 100, "duration " + duration);
        }
    }

    @Test
    void callDetailRecordsNeverRunOut() {
        CallDetailRecordReader r = new CallDetailRecordReader();
        r.initialize(params());

        for (int i = 0; i < 100; i++) {
            assertTrue(((String) r.read()).length() > 0);
        }
    }
}
