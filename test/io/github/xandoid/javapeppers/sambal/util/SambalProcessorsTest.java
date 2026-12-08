package io.github.xandoid.javapeppers.sambal.util;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.sambal.domain.telco.CallDetailRecordReader;
import io.github.xandoid.javapeppers.sambal.fields.TokenField;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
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
        // Inclusive: a grid point can be the maximum itself.
        assertTrue(lat >= 40.0 && lat <= 41.0, "lat " + lat);
        assertTrue(lon >= -75.0 && lon <= -74.0, "lon " + lon);
        assertEquals("REAL", rec.getField("LAT").getMetaData("typeName"));
    }

    @Test
    void gridGeocodesFallInsideTheGrid() {
        GridGeocodeGenerator g = new GridGeocodeGenerator();
        assertTrue(g.initialize(new Object[]{grid()}));

        for (int i = 0; i < 20; i++) {
            assertInGrid(g.processRecord(record("ID", i)));
        }
    }

    @Test
    void gridGeocodesArePointsOfTheGrid() {
        // lat_incr and long_incr used to be required but ignored.
        TreeMap<String, String> m = grid();
        m.put("lat_incr", "0.25");
        m.put("long_incr", "0.5");
        GridGeocodeGenerator g = new GridGeocodeGenerator();
        assertTrue(g.initialize(new Object[]{m}));

        java.util.Set<Double> lats = new java.util.TreeSet<>();
        java.util.Set<Double> lons = new java.util.TreeSet<>();
        for (int i = 0; i < 300; i++) {
            RecordCapsule r = g.processRecord(record("ID", i));
            lats.add((Double) r.getField("LAT").getData());
            lons.add((Double) r.getField("LON").getData());
        }

        assertEquals(java.util.Set.of(40.0, 40.25, 40.5, 40.75, 41.0), lats, "both ends included");
        assertEquals(java.util.Set.of(-75.0, -74.5, -74.0), lons);
    }

    @Test
    void withoutStepsAnyPointInsideCanBeChosen() {
        TreeMap<String, String> m = grid();
        m.remove("lat_incr");
        m.remove("long_incr");
        GridGeocodeGenerator g = new GridGeocodeGenerator();
        assertTrue(g.initialize(new Object[]{m}), "the steps are optional");

        java.util.Set<Double> lats = new java.util.HashSet<>();
        for (int i = 0; i < 50; i++) {
            RecordCapsule r = g.processRecord(record("ID", i));
            assertInGrid(r);
            lats.add((Double) r.getField("LAT").getData());
        }
        assertTrue(lats.size() > 10, "not just grid points: " + lats);
    }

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
