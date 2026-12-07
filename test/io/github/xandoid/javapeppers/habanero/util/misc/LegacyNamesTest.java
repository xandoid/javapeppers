package io.github.xandoid.javapeppers.habanero.util.misc;

import io.github.xandoid.javapeppers.testsupport.LogCapture;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pre-2.0 class names map to the current ones, with one warning per name. */
class LegacyNamesTest {

    @Test
    void oldNamesMapToNewOnes() {
        assertEquals("io.github.xandoid.javapeppers.aleppo.writer.CsvWriterThatDoesNotExist",
                LegacyNames.current("com.codeondemand.javapeppers.aleppo.writer.CsvWriterThatDoesNotExist"));
        assertEquals("io.github.xandoid.javapeppers.x.Y", LegacyNames.current("  com.codeondemand.javapeppers.x.Y "));
    }

    @Test
    void otherNamesAreLeftAlone() {
        assertEquals("io.github.xandoid.javapeppers.x.Y", LegacyNames.current("io.github.xandoid.javapeppers.x.Y"));
        assertEquals("com.example.MyWriter", LegacyNames.current("com.example.MyWriter"));
        assertNull(LegacyNames.current(null));
    }

    @Test
    void eachOldNameIsReportedOnce() {
        try (LogCapture log = LogCapture.of("LegacyNames")) {
            LegacyNames.current("com.codeondemand.javapeppers.once.Only");
            LegacyNames.current("com.codeondemand.javapeppers.once.Only");

            assertEquals(1, log.messages().size(), log.messages().toString());
            assertTrue(log.messages().get(0).contains("pre-2.0 name of io.github.xandoid.javapeppers.once.Only"));
        }
    }
}
