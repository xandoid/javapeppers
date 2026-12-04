package com.codeondemand.javapeppers.aleppo.process;

import com.codeondemand.javapeppers.aleppo.connector.RecordConnector;
import com.codeondemand.javapeppers.aleppo.testsupport.NotifyingProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End to end: an XML dataflow config is loaded by ConfigurationLoader and run
 * by ProcessLauncher, reading a CSV file and writing a pipe-delimited one,
 * with a configured observer listening to the flow's processor.
 */
class ConfigurationFlowTest {

    @TempDir
    Path dir;

    private String config(Path in, Path out, Path observed) {
        return """
                <dataflow>
                  <connector class="com.codeondemand.javapeppers.aleppo.connector.RecordConnector" doheader="true">
                    <observers>
                      <observer class="com.codeondemand.javapeppers.aleppo.observer.FileOutput" file="%s"/>
                    </observers>
                    <source class="com.codeondemand.javapeppers.aleppo.source.RecordSource">
                      <reader class="com.codeondemand.javapeppers.aleppo.reader.FileSourceReader" file="%s"/>
                      <parser class="com.codeondemand.javapeppers.aleppo.parser.DelimiterParser" delimiter=","/>
                    </source>
                    <process>
                      <action class="%s"/>
                    </process>
                    <destination>
                      <builder class="com.codeondemand.javapeppers.aleppo.builder.DelimiterBuilder" delimiter="|"/>
                      <writer class="com.codeondemand.javapeppers.aleppo.writer.FileRecordWriter" file="%s"/>
                    </destination>
                  </connector>
                </dataflow>
                """.formatted(observed, in, NotifyingProcessor.class.getName(), out);
    }

    @Test
    void csvFileFlowsToPipeDelimitedFileAndTheObserverSeesEveryRecord() throws IOException {
        Path in = Files.writeString(dir.resolve("in.csv"), "a,1\nb,2\nc,3\n");
        Path out = dir.resolve("out.txt");
        Path observed = dir.resolve("observed.txt");

        ArrayList<RecordConnector> connectors =
                new ConfigurationLoader().initializeWithString(config(in, out, observed));
        assertNotNull(connectors, "config should load");
        assertEquals(1, connectors.size());

        assertTrue(new ProcessLauncher().process(connectors));

        assertEquals(List.of("FIELD1|FIELD2", "a|1", "b|2", "c|3"), Files.readAllLines(out));
        assertEquals(List.of("seen:a", "seen:b", "seen:c"), Files.readAllLines(observed));
    }

    @Test
    void configWithoutADataflowElementIsRejected() {
        assertEquals(null, new ConfigurationLoader().initializeWithString("<nothing/>"));
    }
}
