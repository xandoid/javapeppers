package io.github.xandoid.javapeppers.aleppo.action;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.testsupport.ClasspathProperties;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.util.List;
import java.util.Properties;
import java.util.stream.IntStream;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** NullAction, AddTimestamp, SplitLabeller, PropertyLoader and EnvironmentVariableLoader. */
class SimpleActionsTest {

    // ---- NullAction ---------------------------------------------------------------

    @Test
    void nullActionPassesTheRecordAfterItsDelay() {
        NullAction a = new NullAction();
        a.initialize(params("delay", "50"));
        RecordCapsule rec = record("N", 1);

        long start = System.nanoTime();
        assertSame(rec, a.processRecord(rec));
        assertTrue(System.nanoTime() - start >= 45_000_000L, "should have waited about 50 ms");
    }

    @Test
    void nullActionKeepsAnInterruptAndStopsWaiting() {
        NullAction a = new NullAction();
        a.initialize(params("delay", "60000"));
        RecordCapsule rec = record("N", 1);

        Thread.currentThread().interrupt();
        try {
            long start = System.nanoTime();
            assertSame(rec, a.processRecord(rec));
            assertTrue(System.nanoTime() - start < 5_000_000_000L, "shouldn't have waited the minute");
            // The flag used to be cleared, so the flow couldn't see the request to stop.
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void nullActionTreatsABlankDelayAsNone() {
        NullAction a = new NullAction();

        assertTrue(assertDoesNotThrow(() -> a.initialize(params("delay", " "))));
        assertSame(null, a.processRecord(null));
    }

    // ---- AddTimestamp -------------------------------------------------------------

    @Test
    void addTimestampAddsTheCurrentTime() {
        AddTimestamp a = new AddTimestamp();
        a.initialize(params());
        long before = System.currentTimeMillis();

        Object ts = field(a.processRecord(record("N", 1)), "timestamp");

        long added = Timestamp.valueOf((String) ts).getTime();
        assertTrue(added >= before - 1000 && added <= System.currentTimeMillis(), "got " + ts);
    }

    @Test
    void addTimestampUsesTheConfiguredLabel() {
        AddTimestamp a = new AddTimestamp();
        a.initialize(params("ts_label", "LOADED_AT"));

        assertNotNull(field(a.processRecord(record("N", 1)), "LOADED_AT"));
    }

    // ---- SplitLabeller ------------------------------------------------------------

    @Test
    void splitLabellerNumbersRecordsRoundRobin() {
        SplitLabeller a = new SplitLabeller();
        a.initialize(params("split_count", "3", "split_label", "PART"));

        List<Object> parts = IntStream.range(0, 7).mapToObj(i -> field(a.processRecord(record("N", i)), "PART")).toList();

        assertEquals(List.of(1, 2, 3, 1, 2, 3, 1), parts);
    }

    // ---- PropertyLoader -----------------------------------------------------------

    private static Properties metadata(RecordCapsule rec) {
        return (Properties) rec.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY);
    }

    @Test
    void propertyLoaderAttachesTheFilesPropertiesToEachRecord() {
        try (ClasspathProperties file = ClasspathProperties.write("region", "west")) {
            PropertyLoader a = new PropertyLoader();
            assertTrue(a.initialize(params("file", file.name())));

            assertEquals("west", metadata(a.processRecord(record("N", 1))).getProperty("region"));
        }
    }

    @Test
    void propertyLoaderMergesIntoPropertiesTheRecordAlreadyHas() {
        try (ClasspathProperties file = ClasspathProperties.write("region", "west")) {
            PropertyLoader a = new PropertyLoader();
            a.initialize(params("file", file.name()));
            RecordCapsule rec = record("N", 1);
            Properties existing = new Properties();
            existing.setProperty("run", "nightly");
            rec.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY, existing);

            a.processRecord(rec);

            assertSame(existing, metadata(rec));
            assertEquals("west", existing.getProperty("region"));
            assertEquals("nightly", existing.getProperty("run"));
        }
    }

    // A dataflow config gives every node the connector's properties before
    // initializing it. PropertyLoader keeps its loaded file in a field of its
    // own, so it still loads the file in that case.
    @Test
    void propertyLoaderLoadsItsFileEvenWhenTheConnectorHasProperties() {
        try (ClasspathProperties file = ClasspathProperties.write("region", "west")) {
            PropertyLoader a = new PropertyLoader();
            a.setProperties(new Properties()); // as ConfigurationLoader does
            a.initialize(params("file", file.name()));

            assertEquals("west", metadata(a.processRecord(record("N", 1))).getProperty("region"));
        }
    }

    // ---- EnvironmentVariableLoader ------------------------------------------------

    @Test
    void environmentVariableLoaderAddsTheNamedVariables() {
        EnvironmentVariableLoader a = new EnvironmentVariableLoader();
        a.initialize(params("varlist", "PATH"));

        assertEquals(System.getenv("PATH"), field(a.processRecord(record("N", 1)), "PATH"));
    }

    @Test
    void environmentVariableLoaderSkipsUnsetVariables() {
        EnvironmentVariableLoader a = new EnvironmentVariableLoader();
        a.initialize(params("varlist", "NO_SUCH_VARIABLE_FOR_TESTS"));

        assertFalse(a.processRecord(record("N", 1)).checkField("NO_SUCH_VARIABLE_FOR_TESTS"));
    }

    @Test
    void environmentVariableLoaderSkipsUnsetVariablesWhenItHasProperties() {
        EnvironmentVariableLoader a = new EnvironmentVariableLoader();
        a.setProperties(new Properties());
        a.initialize(params("varlist", "NO_SUCH_VARIABLE_FOR_TESTS"));

        assertDoesNotThrow(() -> a.processRecord(record("N", 1)));
    }
}
