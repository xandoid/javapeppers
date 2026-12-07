package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.aleppo.parser.DelimiterParser;
import io.github.xandoid.javapeppers.aleppo.process.ConfigurationLoader;
import io.github.xandoid.javapeppers.aleppo.process.ProcessLauncher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** CsvBuilder writes RFC 4180 CSV: values quoted only when they need to be. */
class CsvBuilderTest {

    @TempDir
    Path dir;

    private static CsvBuilder configured(String... keysAndValues) {
        CsvBuilder b = new CsvBuilder();
        assertTrue(b.initialize(params(keysAndValues)));
        return b;
    }

    @Test
    void plainValuesAreJoinedWithoutQuotes() {
        assertEquals("a,1,2.5\n", new CsvBuilder().buildRecord(record("A", "a", "N", 1, "D", 2.5)));
    }

    @Test
    void valuesThatWouldBeMisreadAreQuoted() {
        RecordCapsule r = record("A", "x, y", "B", "He said \"hi\"", "C", "two\nlines", "D", "cr\rhere");

        assertEquals("\"x, y\",\"He said \"\"hi\"\"\",\"two\nlines\",\"cr\rhere\"\n",
                new CsvBuilder().buildRecord(r));
    }

    @Test
    void valuesAreNotTrimmedAndEdgeWhitespaceIsQuoted() {
        assertEquals("\" lead\",\"trail \",in side\n",
                new CsvBuilder().buildRecord(record("A", " lead", "B", "trail ", "C", "in side")));
    }

    @Test
    void nullsAndEmptyValuesAreEmptyFieldsInPlace() {
        assertEquals(",,last\n", new CsvBuilder().buildRecord(record("A", null, "B", "", "C", "last")));
        assertEquals("only\n", new CsvBuilder().buildRecord(record("A", "only")));
    }

    @Test
    void theHeaderHoldsTheQuotedFieldNames() {
        CsvBuilder b = new CsvBuilder();

        assertEquals("ID,\"LAST, FIRST\"\n", b.buildHeader(record("ID", 1, "LAST, FIRST", "x")));
        assertEquals("", b.buildHeader(null));
    }

    @Test
    void quoteAllQuotesEveryValueButNulls() {
        CsvBuilder b = configured("quote_all", "true");

        assertEquals("\"a\",\"1\",\n", b.buildRecord(record("A", "a", "N", 1, "Z", null)));
        assertEquals("\"A\",\"N\"\n", b.buildHeader(record("A", "a", "N", 1)));
    }

    @Test
    void lineEndingsCanBeCrlf() {
        assertEquals("a,b\r\n", configured("line_ending", "crlf").buildRecord(record("A", "a", "B", "b")));
    }

    @Test
    void anotherDelimiterChangesWhatNeedsQuotes() {
        CsvBuilder semi = configured("delimiter", ";");

        assertEquals("1,5;\"a;b\"\n", semi.buildRecord(record("A", "1,5", "B", "a;b")));
        assertEquals("a\tb\n", configured("delimiter", "\\t").buildRecord(record("A", "a", "B", "b")));
        assertEquals("a|b\n", new CsvBuilder("|").buildRecord(record("A", "a", "B", "b")));
    }

    @Test
    void unusableSettingsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new CsvBuilder("\""));
        assertThrows(IllegalArgumentException.class, () -> new CsvBuilder(""));

        CsvBuilder b = new CsvBuilder();
        assertFalse(b.initialize(params("delimiter", "\"")));
        assertEquals("a,b\n", b.buildRecord(record("A", "a", "B", "b")), "keeps the default delimiter");
        assertFalse(new CsvBuilder().initialize(params("line_ending", "cr")));
    }

    @Test
    void delimiterParserReadsTheOutputBack() {
        List<Object> values = List.of("plain", "x, y", "He said \"hi\"", " padded ", "");
        RecordCapsule r = record("A", values.get(0), "B", values.get(1), "C", values.get(2),
                "D", values.get(3), "E", values.get(4));

        String line = ((String) new CsvBuilder().buildRecord(r)).stripTrailing();
        RecordCapsule back = new DelimiterParser(",").parseRecord(line);

        assertNotNull(back, line);
        List<Object> parsed = new ArrayList<>();
        for (int i = 0; i < back.getFieldCount(); i++) {
            parsed.add(back.getField(i).getData());
        }
        // The parser reads an empty field as null, as the builder writes a null.
        List<Object> expected = new ArrayList<>(values.subList(0, 4));
        expected.add(null);
        assertEquals(expected, parsed, line);
    }

    @Test
    void worksInADataflowConfigWithCrlfLineEndings() throws Exception {
        Path in = Files.writeString(dir.resolve("in.csv"), "1,\"Smith, Jane\"\n2,plain\n");
        Path out = dir.resolve("out.csv");
        String config = """
                <dataflow>
                  <connector class="io.github.xandoid.javapeppers.aleppo.connector.RecordConnector" doheader="true">
                    <source class="io.github.xandoid.javapeppers.aleppo.source.RecordSource">
                      <reader class="io.github.xandoid.javapeppers.aleppo.reader.FileSourceReader" file="%s"/>
                      <parser class="io.github.xandoid.javapeppers.aleppo.parser.DelimiterParser" delimiter=","/>
                    </source>
                    <destination>
                      <builder class="io.github.xandoid.javapeppers.aleppo.builder.CsvBuilder" line_ending="crlf"/>
                      <writer class="io.github.xandoid.javapeppers.aleppo.writer.FileRecordWriter" file="%s" trim="false"/>
                    </destination>
                  </connector>
                </dataflow>
                """.formatted(in, out);

        ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(config);
        assertNotNull(connectors, "config should load");
        assertTrue(new ProcessLauncher().process(connectors));

        assertEquals("FIELD1,FIELD2\r\n1,\"Smith, Jane\"\r\n2,plain\r\n", Files.readString(out));
    }
}
