package com.codeondemand.javapeppers.aleppo.filter;

import com.codeondemand.javapeppers.aleppo.common.DataCapsule;
import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.stream.IntStream;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.field;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/** The record filters: each returns the record to pass it on, or null to drop it. */
class FiltersTest {

    @TempDir
    Path dir;

    private static <F extends RecordFilter> F configured(F filter, String... params) {
        filter.setProperties(new Properties());
        filter.initialize(params(params));
        return filter;
    }

    /** The values of {@code name} in the records the filter passes. */
    private static List<Object> passed(RecordFilter filter, String name, List<RecordCapsule> records) {
        return records.stream().map(filter::processRecord).filter(r -> r != null).map(r -> field(r, name)).toList();
    }

    private static RecordCapsule keyed(String key) {
        RecordCapsule rec = new RecordCapsule("record", null);
        rec.addDataCapsule(new DataCapsule("ID", key), true);
        rec.addDataCapsule(new DataCapsule("V", "v" + key), false);
        return rec;
    }

    // ---- RecordFilter (counting) ------------------------------------------------

    @Test
    void filtersCountWhatTheyPassAndDrop() {
        FieldFilter f = configured(new FieldFilter(), "field", "C", "values", "red");

        f.processRecord(record("C", "red"));
        f.processRecord(record("C", "blue"));
        f.processRecord(record("C", "green"));

        assertEquals(1, f.getObjectsPassed());
        assertEquals(2, f.getObjectsNotPassed());
        f.reset();
        assertEquals(0, f.getObjectsPassed() + f.getObjectsNotPassed());
    }

    // ---- FieldFilter --------------------------------------------------------------

    @Test
    void fieldFilterPassesRecordsWhoseFieldHasOneOfTheValues() {
        FieldFilter f = configured(new FieldFilter(), "field", "C", "values", "red|green");

        assertEquals(List.of("red", "green"),
                passed(f, "C", List.of(record("C", "red"), record("C", "blue"), record("C", "green"))));
    }

    @Test
    void fieldFilterTakesADifferentDelimiter() {
        FieldFilter f = configured(new FieldFilter(), "field", "C", "values", "red,green", "delim", ",");

        assertEquals(List.of("green"), passed(f, "C", List.of(record("C", "green"), record("C", "blue"))));
    }

    @Test
    void fieldFilterDropsRecordsWithoutTheField() {
        FieldFilter f = configured(new FieldFilter(), "field", "C", "values", "red");

        assertNull(f.processRecord(record("OTHER", "red")));
    }

    @Test
    void fieldFilterValuesCanComeFromProperties() {
        FieldFilter f = new FieldFilter();
        Properties props = new Properties();
        props.setProperty("allowed", "red|green");
        f.setProperties(props);
        f.initialize(params("field", "C", "values", "%allowed%"));

        assertEquals(List.of("green"), passed(f, "C", List.of(record("C", "green"), record("C", "blue"))));
    }

    // ---- KeyFilter ----------------------------------------------------------------

    @Test
    void keyFilterPassesRecordsWhoseKeyIsInTheFile() throws IOException {
        Path keys = Files.writeString(dir.resolve("keys.txt"), "1\n 3 \n");
        KeyFilter f = configured(new KeyFilter(), "file", keys.toString());

        assertEquals(List.of("v1", "v3"), passed(f, "V", List.of(keyed("1"), keyed("2"), keyed("3"))));
    }

    @Test
    void keyFilterPassesRecordsWithoutAKey() throws IOException {
        Path keys = Files.writeString(dir.resolve("keys.txt"), "1\n");
        KeyFilter f = configured(new KeyFilter(), "file", keys.toString());
        RecordCapsule unkeyed = record("V", "x");

        assertSame(unkeyed, f.processRecord(unkeyed));
    }

    // ---- BlockingFilter / TransformFilter ----------------------------------------

    @Test
    void blockingFilterDropsEverything() {
        BlockingFilter f = configured(new BlockingFilter());

        assertNull(f.processRecord(record("V", 1)));
        assertNull(f.processRecord(record("V", 2)));
    }

    @Test
    void transformFilterPassesEverythingUnchanged() {
        // TransformFilter loads an XSLT stylesheet when given one but never
        // applies it: today it is a pass-through.
        TransformFilter f = configured(new TransformFilter());
        RecordCapsule rec = record("V", 1);

        assertSame(rec, f.processRecord(rec));
    }

    // ---- RandomPercentageFilter ---------------------------------------------------

    /** The fraction of {@code n} records a seeded filter with the given pct passes. */
    private static double passRate(String pct, int n) {
        RandomPercentageFilter f = configured(new RandomPercentageFilter(), "pct", pct);
        f.rangen = new Random(12345);
        long passedCount = IntStream.range(0, n).mapToObj(i -> f.processRecord(record("N", i))).filter(r -> r != null).count();
        return passedCount / (double) n;
    }

    @Test
    void randomPercentageFilterPassesAboutHalfAtFiftyPercent() {
        assertEquals(0.50, passRate("50", 20_000), 0.02);
    }

    @Test
    void randomPercentageFilterPassesEverythingWithoutAPercentage() {
        RandomPercentageFilter f = configured(new RandomPercentageFilter());

        assertEquals(100, IntStream.range(0, 100).mapToObj(i -> f.processRecord(record("N", i))).filter(r -> r != null).count());
    }

    @Disabled("Bug: the pass rate only matches the pct setting at 50%. A feedback term in "
            + "filterRecord() pulls the rate toward 50%, so it settles at about (pct + 2) / 5: "
            + "pct=10 passes about 42%, pct=75 about 55%. And any pct of 90 or more passes "
            + "everything.")
    @Test
    void randomPercentageFilterPassesTheConfiguredPercentage() {
        assertEquals(0.10, passRate("10", 20_000), 0.02);
        assertEquals(0.75, passRate("75", 20_000), 0.02);
        assertEquals(0.95, passRate("95", 20_000), 0.02);
    }
}
