package io.github.xandoid.javapeppers.aleppo.process;

import io.github.xandoid.javapeppers.aleppo.action.AleppoProcess;
import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.testsupport.LogCapture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Configs written for 1.x, with com.codeondemand.javapeppers class names, still work. */
class LegacyConfigTest {

    private static final String OLD = "com.codeondemand.javapeppers.aleppo.";

    @TempDir
    Path dir;

    @Test
    void aConfigWithPre20ClassNamesLoadsRunsAndWarnsOncePerName() throws Exception {
        Path in = Files.writeString(dir.resolve("in.csv"), "a,1\nb,2\n");
        Path out = dir.resolve("out.csv");
        // Covers the loader's special cases (DelimiterParser, FileRecordWriter) and
        // classes it creates by name (connector, source, reader, builder, step).
        String config = """
                <dataflow>
                  <connector class="%1$sconnector.RecordConnector">
                    <source class="%1$ssource.RecordSource">
                      <reader class="%1$sreader.FileSourceReader" file="%2$s"/>
                      <parser class="%1$sparser.DelimiterParser" delimiter=","/>
                    </source>
                    <process>
                      <filter class="%1$sfilter.RandomPercentageFilter" pct="100"/>
                    </process>
                    <destination>
                      <builder class="%1$sbuilder.CsvBuilder"/>
                      <writer class="%1$swriter.FileRecordWriter" file="%3$s"/>
                    </destination>
                  </connector>
                </dataflow>
                """.formatted(OLD, in, out);

        try (LogCapture log = LogCapture.of("LegacyNames")) {
            ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(config);
            assertNotNull(connectors, "the config should load");
            assertTrue(new ProcessLauncher().process(connectors));

            List<String> warnings = log.messages();
            assertTrue(warnings.stream().anyMatch(w -> w.contains(OLD + "writer.FileRecordWriter is the pre-2.0 name of "
                    + "io.github.xandoid.javapeppers.aleppo.writer.FileRecordWriter")), warnings.toString());
            assertEquals(warnings.size(), warnings.stream().distinct().count(), "each name once: " + warnings);
        }
        assertEquals(List.of("a,1", "b,2"), Files.readAllLines(out));
    }

    @Test
    void anAleppoProcessRunnableCanHaveItsPre20Name() {
        AleppoProcess process = new AleppoProcess();

        assertTrue(process.initialize(params("runnable", OLD + "action.NullRunnable")));
    }
}
