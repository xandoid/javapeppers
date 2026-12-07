package io.github.xandoid.javapeppers.aleppo.process;

import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.aleppo.testsupport.NotifyingProcessor;
import io.github.xandoid.javapeppers.aleppo.testsupport.TestDatabase;
import io.github.xandoid.javapeppers.testsupport.ClasspathProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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
                  <connector class="io.github.xandoid.javapeppers.aleppo.connector.RecordConnector" doheader="true">
                    <observers>
                      <observer class="io.github.xandoid.javapeppers.aleppo.observer.FileOutput" file="%s"/>
                    </observers>
                    <source class="io.github.xandoid.javapeppers.aleppo.source.RecordSource">
                      <reader class="io.github.xandoid.javapeppers.aleppo.reader.FileSourceReader" file="%s"/>
                      <parser class="io.github.xandoid.javapeppers.aleppo.parser.DelimiterParser" delimiter=","/>
                    </source>
                    <process>
                      <action class="%s"/>
                    </process>
                    <destination>
                      <builder class="io.github.xandoid.javapeppers.aleppo.builder.DelimiterBuilder" delimiter="|"/>
                      <writer class="io.github.xandoid.javapeppers.aleppo.writer.FileRecordWriter" file="%s"/>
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

    @Test
    void csvFileLoadsIntoADatabaseTable() throws IOException, SQLException {
        Path in = Files.writeString(dir.resolve("in.csv"), "1,alice\n2,bob\n");
        try (TestDatabase db = new TestDatabase().sql("CREATE TABLE PEOPLE (ID INT, NAME VARCHAR(20))");
             // The connector's file attribute names a classpath properties file;
             // the database writer takes its db.* settings from it.
             ClasspathProperties dbProps = ClasspathProperties.write(
                     db.props("", "db.query", "INSERT INTO PEOPLE (ID, NAME) VALUES (?, ?)"))) {
            String config = """
                    <dataflow>
                      <connector class="io.github.xandoid.javapeppers.aleppo.connector.RecordConnector" file="%s">
                        <source class="io.github.xandoid.javapeppers.aleppo.source.RecordSource">
                          <reader class="io.github.xandoid.javapeppers.aleppo.reader.FileSourceReader" file="%s"/>
                          <parser class="io.github.xandoid.javapeppers.aleppo.parser.DelimiterParser" delimiter=","/>
                        </source>
                        <destination>
                          <builder class="io.github.xandoid.javapeppers.aleppo.builder.NullBuilder"/>
                          <writer class="io.github.xandoid.javapeppers.aleppo.writer.DBRecordWriter"/>
                        </destination>
                      </connector>
                    </dataflow>
                    """.formatted(dbProps.name(), in);

            ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(config);
            assertTrue(new ProcessLauncher().process(connectors));

            assertEquals(List.of(Map.of("ID", 1, "NAME", "alice"), Map.of("ID", 2, "NAME", "bob")),
                    db.rows("SELECT ID, NAME FROM PEOPLE ORDER BY ID"));
        }
    }
}
