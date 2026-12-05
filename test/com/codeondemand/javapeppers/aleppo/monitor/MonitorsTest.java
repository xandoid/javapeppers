package com.codeondemand.javapeppers.aleppo.monitor;

import com.codeondemand.javapeppers.aleppo.common.DataCapsule;
import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.aleppo.testsupport.RecordingObserver;
import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics;
import org.apache.commons.math3.stat.descriptive.SummaryStatistics;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Monitors watch records go by and report on them; they always pass the record on. */
class MonitorsTest {

    @TempDir
    Path dir;

    // ---- MonitorProcess (via FlowCountMonitor) --------------------------------------

    @Test
    void monitorsPassRecordsOnAndCountThem() {
        FlowCountMonitor m = new FlowCountMonitor();
        m.initialize(params());
        RecordCapsule rec = record("N", 1);

        assertSame(rec, m.processRecord(rec));
        m.processRecord(record("N", 2));

        assertEquals(2, m.getRecordCount());
        m.reset();
        assertEquals(0, m.getRecordCount());
    }

    // ---- FlowCountMonitor -----------------------------------------------------------

    @Test
    void flowCountMonitorPublishesProgressEveryIntervalWhenAsked() {
        FlowCountMonitor m = new FlowCountMonitor();
        m.initialize(params("interval", "2", "do_notify", "true", "show_time", "false"));
        RecordingObserver observer = new RecordingObserver();
        m.addFlowEventListener(observer);

        for (int i = 0; i < 5; i++) {
            m.processRecord(record("N", i));
        }

        List<String> events = observer.notifications().stream().map(n -> (String) n.arg()).toList();
        assertEquals(2, events.size(), "one event per 2 records");
        assertTrue(events.get(0).contains("\"count\":2"), events.get(0));
        assertTrue(events.get(1).contains("\"count\":4"), events.get(1));
        assertTrue(events.get(0).contains("\"name\":\"FlowCountMonitor\""), events.get(0));
    }

    @Test
    void flowCountMonitorPublishesNothingWithoutDoNotify() {
        FlowCountMonitor m = new FlowCountMonitor();
        m.initialize(params("interval", "1", "show_time", "false"));
        RecordingObserver observer = new RecordingObserver();
        m.addFlowEventListener(observer);

        m.processRecord(record("N", 1));

        assertTrue(observer.notifications().isEmpty());
    }

    // ---- FieldStatistics ------------------------------------------------------------

    /** A FieldStatistics watching A (descriptive) and B (summary), as a config record would set it up. */
    private static FieldStatistics fieldStatistics(String... params) {
        RecordCapsule spec = new RecordCapsule("record", null);
        spec.addDataCapsule(new DataCapsule("A", null), false);
        DataCapsule b = new DataCapsule("B", null);
        b.setMetaData("stat_type", "summary");
        spec.addDataCapsule(b, false);

        FieldStatistics s = new FieldStatistics();
        s.setProcessData(spec);
        s.setProperties(new Properties());
        s.initialize(params(params));
        return s;
    }

    @Test
    void fieldStatisticsCollectsTheConfiguredFields() {
        FieldStatistics s = fieldStatistics();
        for (int v : new int[]{1, 2, 3, 4}) {
            s.processRecord(record("A", v, "B", v * 10, "C", 99));
        }

        DescriptiveStatistics a = (DescriptiveStatistics) s.stats.get("A");
        SummaryStatistics b = (SummaryStatistics) s.stats.get("B");
        assertEquals(2.5, a.getMean());
        assertEquals(4, a.getN());
        assertEquals(40.0, b.getMax());
        assertEquals(List.of("A", "B"), List.copyOf(s.stats.keySet()), "C isn't configured, so it isn't tracked");
    }

    @Test
    void fieldStatisticsResetClearsTheValues() {
        FieldStatistics s = fieldStatistics();
        s.processRecord(record("A", 1, "B", 2));

        s.reset();

        assertEquals(0, ((DescriptiveStatistics) s.stats.get("A")).getN());
        assertEquals(0, ((SummaryStatistics) s.stats.get("B")).getN());
    }

    @Disabled("Bug: done() writes the report through a new FileRecordWriter without giving "
            + "it parameters or properties, which FileRecordWriter.initialize() reads, so "
            + "writing the report to a file throws a NullPointerException.")
    @Test
    void fieldStatisticsWritesItsReportToTheFile() throws IOException {
        Path out = dir.resolve("stats.txt");
        FieldStatistics s = fieldStatistics("file", out.toString());
        s.processRecord(record("A", 1, "B", 2));

        assertDoesNotThrow(s::done);

        assertTrue(Files.readString(out).contains("Statistics for A"));
    }

    // ---- FieldFrequency -------------------------------------------------------------

    /** The report row for {@code name}, split on "|". */
    private static List<String> row(Path report, String name) throws IOException {
        return Files.readAllLines(report).stream()
                .filter(l -> l.startsWith(name + "|"))
                .map(l -> Arrays.asList(l.split("\\|", -1)))
                .findFirst().orElseThrow();
    }

    private Path frequencies(RecordCapsule... records) {
        Path out = dir.resolve("freq.txt");
        FieldFrequency f = new FieldFrequency();
        f.initialize(params("file", out.toString()));
        for (RecordCapsule r : records) {
            f.processRecord(r);
        }
        f.done();
        return out;
    }

    @Test
    void fieldFrequencyReportsCountsMinMaxAndDistinctValues() throws IOException {
        Path report = frequencies(record("C", "red", "N", 5), record("C", "blue", "N", -2), record("C", null, "N", 9));

        List<String> c = row(report, "C");
        assertEquals("2", c.get(1), "non-null count");
        assertEquals("blue", c.get(3), "min");
        assertEquals("red", c.get(4), "max");
        assertEquals("2", c.get(5), "distinct values");

        List<String> n = row(report, "N");
        assertEquals("3", n.get(1));
        assertEquals("-2.0", n.get(3));
        assertEquals("9.0", n.get(4));
    }

    @Disabled("Bug: the first value seen for a field is stored with a count of 0, so it is "
            + "under-counted by one (here red appears twice but is reported as 1).")
    @Test
    void fieldFrequencyCountsEveryOccurrenceOfAValue() throws IOException {
        Path report = frequencies(record("C", "red"), record("C", "red"), record("C", "blue"));

        List<String> c = row(report, "C");
        // ... | uniq | val_0 | count_0 | val_1 | count_1 (values in sorted order)
        assertEquals(List.of("blue", "1", "red", "2"), c.subList(6, 10));
    }
}
