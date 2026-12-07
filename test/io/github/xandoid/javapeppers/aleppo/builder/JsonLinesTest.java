package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.aleppo.parser.JsonLinesParser;
import io.github.xandoid.javapeppers.aleppo.process.ConfigurationLoader;
import io.github.xandoid.javapeppers.aleppo.process.ProcessLauncher;
import io.github.xandoid.javapeppers.testsupport.LogCapture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JsonLinesBuilder and JsonLinesParser: one JSON object per line. */
class JsonLinesTest {

    @TempDir
    Path dir;

    private static String build(RecordCapsule r, String... params) {
        JsonLinesBuilder b = new JsonLinesBuilder();
        b.initialize(params(params));
        return (String) b.buildRecord(r);
    }

    private static RecordCapsule parse(String line, String... params) {
        JsonLinesParser p = new JsonLinesParser();
        p.initialize(params(params));
        return p.parseRecord(line);
    }

    private static List<String> names(RecordCapsule r) {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < r.getFieldCount(); i++) {
            names.add(r.getField(i).getName());
        }
        return names;
    }

    // ---- JsonLinesBuilder -------------------------------------------------------------

    @Test
    void writesOneObjectPerLineInFieldOrder() {
        assertEquals("{\"Z\":\"last?\",\"A\":1}\n", build(record("Z", "last?", "A", 1)));
    }

    @Test
    void valuesKeepTheirJsonTypes() {
        RecordCapsule r = record("I", 42, "L", 5_000_000_000L, "D", 2.5, "F", 0.1f,
                "BD", new BigDecimal("12.30"), "BI", new BigInteger("123456789012345678901234567890"),
                "B", true, "N", null, "NAN", Double.NaN);

        assertEquals("{\"I\":42,\"L\":5000000000,\"D\":2.5,\"F\":0.1,\"BD\":12.30,"
                + "\"BI\":123456789012345678901234567890,\"B\":true,\"N\":null,\"NAN\":\"NaN\"}\n", build(r));
    }

    @Test
    void datesAndBytesAreIsoAndBase64Strings() {
        RecordCapsule r = record("TS", Timestamp.valueOf("2021-06-15 15:30:45"),
                "D", java.sql.Date.valueOf("2021-06-15"), "LD", LocalDate.of(2021, 6, 15),
                "U", new java.util.Date(0), "BYTES", new byte[]{1, 2, 3});

        assertEquals("{\"TS\":\"2021-06-15T15:30:45\",\"D\":\"2021-06-15\",\"LD\":\"2021-06-15\","
                + "\"U\":\"1970-01-01T00:00:00Z\",\"BYTES\":\"AQID\"}\n", build(r));
    }

    @Test
    void textIsEscapedSoItStaysOnOneLine() {
        String line = build(record("T", "two\nlines, \"quoted\"\ttab\\"));

        assertEquals("{\"T\":\"two\\nlines, \\\"quoted\\\"\\ttab\\\\\"}\n", line);
        assertEquals(1, line.split("\n").length);
    }

    @Test
    void fieldsSelectsAndOrdersMembersAndMissingOnesAreNull() {
        assertEquals("{\"B\":\"b\",\"MISSING\":null}\n",
                build(record("A", "a", "B", "b"), "fields", "B|MISSING"));
    }

    @Test
    void thereIsNoHeader() {
        assertEquals("", new JsonLinesBuilder().buildHeader(record("A", 1)));
    }

    // ---- JsonLinesParser --------------------------------------------------------------

    @Test
    void readsEveryMemberInOrderWithJavaTypes() {
        RecordCapsule r = parse("{\"S\":\"text\",\"I\":42,\"L\":5000000000,"
                + "\"BI\":123456789012345678901234567890,\"D\":2.50,\"B\":false,\"N\":null}");

        assertEquals(List.of("S", "I", "L", "BI", "D", "B", "N"), names(r));
        assertEquals("text", field(r, "S"));
        assertEquals(42, field(r, "I"));
        assertEquals(5_000_000_000L, field(r, "L"));
        assertEquals(new BigInteger("123456789012345678901234567890"), field(r, "BI"));
        assertEquals(new BigDecimal("2.50"), field(r, "D"));
        assertEquals(false, field(r, "B"));
        assertNull(field(r, "N"));
    }

    @Test
    void nestedValuesAreKeptAsJsonText() {
        RecordCapsule r = parse("{\"O\":{\"x\":1},\"A\":[1,\"two\"]}");

        assertEquals("{\"x\":1}", field(r, "O"));
        assertEquals("[1,\"two\"]", field(r, "A"));
    }

    @Test
    void fieldsSelectsMembersAndMissingOnesAreNull() {
        RecordCapsule r = parse("{\"A\":1,\"B\":2,\"C\":3}", "fields", "C|A|MISSING");

        assertEquals(List.of("C", "A", "MISSING"), names(r));
        assertEquals(3, field(r, "C"));
        assertNull(field(r, "MISSING"));
    }

    @Test
    void aByteOrderMarkIsIgnored() {
        assertEquals(1, field(parse("﻿{\"A\":1}"), "A"));
    }

    @Test
    void blankAndInvalidLinesEndTheInputAndBadOnesAreLogged() {
        assertNull(parse("   "));
        assertNull(parse(null));
        try (LogCapture log = LogCapture.of("JsonLinesParser")) {
            assertNull(parse("{\"A\":"));
            assertNull(parse("[1,2]"));
            assertTrue(String.join("\n", log.messages()).contains("Not valid JSON"), String.join("\n", log.messages()));
            assertTrue(String.join("\n", log.messages()).contains("Not a JSON object: [1,2]"), String.join("\n", log.messages()));
        }
    }

    // ---- together ---------------------------------------------------------------------

    @Test
    void theParserReadsBackWhatTheBuilderWrites() {
        RecordCapsule original = record("NAME", "Smith, \"Jane\"\nJr.", "AGE", 41, "BIG", 5_000_000_000L,
                "SCORE", new BigDecimal("98.6"), "ACTIVE", true, "NOTE", null);

        RecordCapsule back = parse(build(original).stripTrailing());

        assertEquals(names(original), names(back));
        for (String name : names(original)) {
            assertEquals(field(original, name), field(back, name), name);
        }
    }

    @Test
    void worksInADataflowConfig() throws Exception {
        Path in = Files.writeString(dir.resolve("in.jsonl"),
                "{\"id\":1,\"name\":\"Ann\",\"tags\":[\"a\"]}\n{\"id\":2,\"name\":\"Bo\"}\n");
        Path out = dir.resolve("out.jsonl");
        String config = """
                <dataflow>
                  <connector class="io.github.xandoid.javapeppers.aleppo.connector.RecordConnector">
                    <source class="io.github.xandoid.javapeppers.aleppo.source.RecordSource">
                      <reader class="io.github.xandoid.javapeppers.aleppo.reader.FileSourceReader" file="%s"/>
                      <parser class="io.github.xandoid.javapeppers.aleppo.parser.JsonLinesParser" fields="name|id"/>
                    </source>
                    <destination>
                      <builder class="io.github.xandoid.javapeppers.aleppo.builder.JsonLinesBuilder"/>
                      <writer class="io.github.xandoid.javapeppers.aleppo.writer.FileRecordWriter" file="%s"/>
                    </destination>
                  </connector>
                </dataflow>
                """.formatted(in, out);

        ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(config);
        assertNotNull(connectors, "config should load");
        assertTrue(new ProcessLauncher().process(connectors));

        assertEquals(List.of("{\"name\":\"Ann\",\"id\":1}", "{\"name\":\"Bo\",\"id\":2}"), Files.readAllLines(out));
    }

    @Test
    void timestampsComeBackAsIsoText() {
        LocalDateTime t = LocalDateTime.of(2021, 6, 15, 15, 30, 45);

        assertEquals("2021-06-15T15:30:45",
                field(parse(build(record("T", Timestamp.valueOf(t))).stripTrailing()), "T"));
    }
}
