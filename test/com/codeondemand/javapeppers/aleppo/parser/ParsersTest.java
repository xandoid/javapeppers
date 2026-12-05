package com.codeondemand.javapeppers.aleppo.parser;

import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.field;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The record parsers turn what a reader returns (a line, a JSON string, an
 * XML node) into a RecordCapsule. ParserFactory builds the delimited and
 * fixed-format parsers, with field layouts read from a format file whose
 * lines are: name, SQL type, is-key[, start, length].
 */
class ParsersTest {

    @TempDir
    Path dir;

    private static Map<String, Object> fields(RecordCapsule rec) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < rec.getFieldCount(); i++) {
            m.put(rec.getField(i).getName(), rec.getField(i).getData());
        }
        return m;
    }

    private Path format(String lines) throws IOException {
        return Files.writeString(dir.resolve("format.txt"), lines);
    }

    // ---- DelimiterParser ----------------------------------------------------------

    @Test
    void delimiterParserNamesFieldsByPositionWithoutALayout() {
        RecordParser p = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, "|");

        assertEquals(Map.of("FIELD1", "a", "FIELD2", "b", "FIELD3", "c"), fields(p.parseRecord("a|b|c")));
    }

    @Test
    void delimiterParserReadsAnEmptyFieldAsNull() {
        RecordParser p = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, "|");

        RecordCapsule rec = p.parseRecord("a||c");

        assertNull(field(rec, "FIELD2"));
        assertEquals("c", field(rec, "FIELD3"));
    }

    @Test
    void delimiterParserDoesNotSplitOnCommasInsideQuotes() {
        RecordParser p = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, ",");

        assertEquals(2, p.parseRecord("\"a,b\",c").getFieldCount());
    }

    @Disabled("Bug: a quoted CSV value keeps its quote characters (\"a,b\" is read as the "
            + "five characters \"a,b\" rather than a,b).")
    @Test
    void delimiterParserRemovesCsvQuotes() {
        RecordParser p = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, ",");

        assertEquals("a,b", field(p.parseRecord("\"a,b\",c"), "FIELD1"));
    }

    @Test
    void delimiterParserAppliesTheFormatFileLayout() throws IOException {
        Path fmt = format("ID,INTEGER,true\nNAME,VARCHAR,false\nSCORE,DECIMAL,false\n");
        RecordParser p = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, new String[]{"|", fmt.toString()});

        RecordCapsule rec = p.parseRecord("7| Ann |1.5");

        assertEquals(7, field(rec, "ID"));
        assertEquals("Ann", field(rec, "NAME"), "text values are trimmed");
        assertEquals(1.5f, field(rec, "SCORE"));
        assertEquals("7", rec.getKeyString(), "ID is the key");
        assertEquals(Types.INTEGER, rec.getField("ID").getMetaData("type"));
    }

    @Test
    void dummyFieldsInTheLayoutAreSkipped() throws IOException {
        Path fmt = format("ID,INTEGER,false\ndummy1,VARCHAR,false\nNAME,VARCHAR,false\n");
        RecordParser p = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, new String[]{"|", fmt.toString()});

        assertEquals(Map.of("ID", 1, "NAME", "x"), fields(p.parseRecord("1|ignored|x")));
    }

    @Disabled("Bug: with a field layout, a line with fewer values than the layout (or, for "
            + "commas, one ending in empty values) throws ArrayIndexOutOfBoundsException "
            + "instead of reading the missing values as null.")
    @Test
    void aShortLineReadsMissingFieldsAsNull() throws IOException {
        Path fmt = format("A,VARCHAR,false\nB,VARCHAR,false\nC,VARCHAR,false\n");
        RecordParser pipe = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, new String[]{"|", fmt.toString()});
        RecordParser comma = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, new String[]{",", fmt.toString()});

        RecordCapsule shortLine = assertDoesNotThrow(() -> pipe.parseRecord("a|b"));
        RecordCapsule trailingEmpty = assertDoesNotThrow(() -> comma.parseRecord("a,b,"));

        assertNull(field(shortLine, "C"));
        assertNull(field(trailingEmpty, "C"));
    }

    // ---- FixedFormatParser --------------------------------------------------------

    @Test
    void fixedFormatParserCutsFieldsByPosition() throws IOException {
        Path fmt = format("ID,INTEGER,true,1,3\nNAME,VARCHAR,false,4,6\nAMT,DECIMAL,false,10,5\n");
        RecordParser p = ParserFactory.createParser(ParserFactory.FIXED_FORMAT_PARSER, fmt.toString());

        RecordCapsule rec = p.parseRecord("042Ann   12.50 ");

        assertEquals(42, field(rec, "ID"));
        assertEquals("Ann", field(rec, "NAME"));
        assertEquals(12.5f, field(rec, "AMT"));
    }

    @Disabled("Bug: a field that ends exactly at the end of the line is dropped (read as "
            + "null): the bounds check uses > where it needs >=.")
    @Test
    void fixedFormatParserReadsAFieldEndingAtTheEndOfTheLine() throws IOException {
        Path fmt = format("ID,INTEGER,false,1,3\nNAME,VARCHAR,false,4,3\n");
        RecordParser p = ParserFactory.createParser(ParserFactory.FIXED_FORMAT_PARSER, fmt.toString());

        assertEquals("Ann", field(p.parseRecord("042Ann"), "NAME"));
    }

    @Disabled("Bug: INTEGER values are parsed through Float, so whole numbers above "
            + "16,777,216 lose their last digits (123456789 becomes 123456792).")
    @Test
    void fixedFormatParserKeepsLargeIntegersExact() throws IOException {
        Path fmt = format("N,INTEGER,false,1,9\nX,VARCHAR,false,10,1\n");
        RecordParser p = ParserFactory.createParser(ParserFactory.FIXED_FORMAT_PARSER, fmt.toString());

        assertEquals(123456789, field(p.parseRecord("123456789x "), "N"));
    }

    @Disabled("Bug: DECIMAL values are parsed as Float in both the fixed-format and "
            + "delimited parsers, which keeps only about 7 significant digits "
            + "(1234567.89 becomes 1234567.9).")
    @Test
    void decimalValuesKeepAllTheirDigits() throws IOException {
        Path delimFmt = format("AMT,DECIMAL,false\n");
        RecordParser delim = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, new String[]{"|", delimFmt.toString()});

        Object amt = field(delim.parseRecord("1234567.89"), "AMT");

        assertEquals(0, new BigDecimal("1234567.89").compareTo(new BigDecimal(amt.toString())), "got " + amt);
    }

    // ---- ParserFactory --------------------------------------------------------------

    @Test
    void parserFactoryRejectsUnknownTypes() {
        assertNull(ParserFactory.createParser(99, ","));
    }

    @Disabled("Bug: if a format file is missing or unreadable, ParserFactory calls "
            + "System.exit(1), ending the whole JVM (and everything else running in it) "
            + "instead of failing to create the parser. Checked in a separate JVM.")
    @Test
    void aMissingFormatFileDoesNotEndTheJvm() throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Process probe = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"),
                ParserFactoryExitProbe.class.getName())
                .redirectErrorStream(true)
                .start();
        String output = new String(probe.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(probe.waitFor(60, TimeUnit.SECONDS));

        assertEquals(0, probe.exitValue(), output);
        assertTrue(output.contains("returned"), output);
    }

    // ---- NullRecordParser -----------------------------------------------------------

    @Test
    void nullParserWrapsAnythingInARecord() {
        NullRecordParser p = new NullRecordParser();

        RecordCapsule rec = p.parseRecord("raw line");

        assertEquals("record", rec.getName());
        assertEquals("raw line", field(rec, "data"));
    }

    @Test
    void nullParserPassesRecordsThroughAndHonoursNames() {
        NullRecordParser p = new NullRecordParser();
        p.initialize(params("record", "line", "field", "TEXT"));
        RecordCapsule rec = record("A", 1);

        assertSame(rec, p.parseRecord(rec));
        assertEquals("x", field(p.parseRecord("x"), "TEXT"));
        assertNull(p.parseRecord(null));
    }

    // ---- JSONParser -------------------------------------------------------------------

    @Test
    void jsonParserPicksTheListedFields() {
        JSONParser p = new JSONParser();
        p.initialize(params("fields", "name|city"));

        assertEquals(Map.of("name", "Ann", "city", "Oslo"),
                fields(p.parseRecord("{\"name\":\"Ann\",\"city\":\"Oslo\",\"other\":\"x\"}")));
    }

    @Test
    void jsonParserSkipsMissingFields() {
        JSONParser p = new JSONParser();
        p.initialize(params("fields", "name|city"));

        assertEquals(Map.of("name", "Ann"), fields(p.parseRecord("{\"name\":\"Ann\"}")));
    }

    @Disabled("Bug: JSONParser reads every field with getJsonString, so a number, boolean "
            + "or null in the JSON throws ClassCastException.")
    @Test
    void jsonParserReadsNumbersAndBooleans() {
        JSONParser p = new JSONParser();
        p.initialize(params("fields", "count|ok"));

        RecordCapsule rec = assertDoesNotThrow(() -> p.parseRecord("{\"count\":5,\"ok\":true}"));

        assertEquals("5", String.valueOf(field(rec, "count")));
        assertEquals("true", String.valueOf(field(rec, "ok")));
    }

    // ---- XMLNodeParser ----------------------------------------------------------------

    private static org.w3c.dom.Element element(String xml) throws Exception {
        return DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))).getDocumentElement();
    }

    @Test
    void xmlNodeParserMakesAFieldPerChildElement() throws Exception {
        RecordCapsule rec = new XMLNodeParser().parseRecord(element("<item name=\"order\"><id>1</id><qty>2</qty></item>"));

        assertEquals("order", rec.getName());
        assertEquals(2, rec.getFieldCount());
        assertInstanceOf(org.w3c.dom.Node.class, field(rec, "id"));
        assertEquals("2", ((org.w3c.dom.Node) field(rec, "qty")).getTextContent());
    }

    @Disabled("Bug: XMLNodeParser takes the record name from a \"name\" attribute and throws "
            + "a NullPointerException when the node has none.")
    @Test
    void xmlNodeParserHandlesANodeWithoutAName() throws Exception {
        assertDoesNotThrow(() -> new XMLNodeParser().parseRecord(element("<item><id>1</id></item>")));
    }
}
