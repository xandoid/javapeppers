package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        RecordParser p = ParserFactory.delimited("|", null);

        assertEquals(Map.of("FIELD1", "a", "FIELD2", "b", "FIELD3", "c"), fields(p.parseRecord("a|b|c")));
    }

    @Test
    void delimiterParserReadsAnEmptyFieldAsNull() {
        RecordParser p = ParserFactory.delimited("|", null);

        RecordCapsule rec = p.parseRecord("a||c");

        assertNull(field(rec, "FIELD2"));
        assertEquals("c", field(rec, "FIELD3"));
    }

    @Test
    void delimiterParserDoesNotSplitOnCommasInsideQuotes() {
        RecordParser p = ParserFactory.delimited(",", null);

        assertEquals(2, p.parseRecord("\"a,b\",c").getFieldCount());
    }

    @Test
    void delimiterParserRemovesCsvQuotes() {
        RecordParser p = ParserFactory.delimited(",", null);

        assertEquals("a,b", field(p.parseRecord("\"a,b\",c"), "FIELD1"));
    }

    @Test
    void delimiterParserTurnsDoubledQuotesBackIntoQuotes() {
        RecordParser p = ParserFactory.delimited(",", null);

        assertEquals("say \"hi\"", field(p.parseRecord("\"say \"\"hi\"\"\",x"), "FIELD1"));
    }

    @Test
    void theDelimiterIsTakenAsWritten() {
        RecordParser dot = ParserFactory.delimited(".", null);
        RecordParser plus = ParserFactory.delimited("+", null);
        RecordParser multi = ParserFactory.delimited("::", null);

        // "." used to be a regular expression matching every character.
        assertEquals(Map.of("FIELD1", "a", "FIELD2", "b", "FIELD3", "c"), fields(dot.parseRecord("a.b.c")));
        assertEquals(2, plus.parseRecord("a+b").getFieldCount());
        assertEquals(Map.of("FIELD1", "a", "FIELD2", "b:c"), fields(multi.parseRecord("a::b:c")));
    }

    @Test
    void backslashEscapesInTheDelimiter() {
        RecordParser tab = ParserFactory.delimited("\\t", null);
        RecordParser escapedPipe = ParserFactory.delimited("\\|", null);
        RecordParser realTab = ParserFactory.delimited("\t", null);

        assertEquals(2, tab.parseRecord("a\tb").getFieldCount());
        assertEquals(2, escapedPipe.parseRecord("a|b").getFieldCount());
        assertEquals(2, realTab.parseRecord("a\tb").getFieldCount());
    }

    @Test
    void quotesWorkWithAnyDelimiter() {
        RecordParser pipe = ParserFactory.delimited("|", null);
        RecordParser tab = ParserFactory.delimited("\t", null);

        assertEquals(Map.of("FIELD1", "a|b", "FIELD2", "c"), fields(pipe.parseRecord("\"a|b\"|c")));
        assertEquals("x\ty", field(tab.parseRecord("\"x\ty\"\tz"), "FIELD1"));
    }

    @Test
    void quoteEdgeCases() {
        RecordParser p = ParserFactory.delimited(",", null);

        assertEquals("b, c", field(p.parseRecord("a,  \"b, c\"  ,d"), "FIELD2"), "blanks around a quoted value");
        assertEquals(" padded ", field(p.parseRecord("\" padded \",x"), "FIELD1"), "a quoted value keeps its spaces");
        assertEquals("5\" pipe", field(p.parseRecord("5\" pipe,x"), "FIELD1"), "a quote inside a value is kept");
        assertEquals("open, rest", field(p.parseRecord("\"open, rest"), "FIELD1"), "an unclosed quote takes the rest");
        assertNull(field(p.parseRecord("\"\",x"), "FIELD1"), "empty quotes are blank");
        assertEquals(3, p.parseRecord("a,b,").getFieldCount(), "a trailing delimiter ends with an empty value");
    }

    @Test
    void withoutALayoutValuesAreTrimmedAndBlankIsNull() {
        RecordParser p = ParserFactory.delimited("|", null);

        RecordCapsule rec = p.parseRecord(" a | |c");

        assertEquals("a", field(rec, "FIELD1"));
        assertNull(field(rec, "FIELD2"));
    }

    @Test
    void numbersWithSpacesAndBigNumbersAreRead() throws IOException {
        Path fmt = format("A,INTEGER,false\nB,INTEGER,false\nC,DECIMAL,false\n");
        RecordParser p = ParserFactory.delimited(",", fmt.toString());

        // " 2" and 3000000000 used to be read as null.
        RecordCapsule rec = p.parseRecord("3000000000, 2 , 1.5");

        assertEquals(3000000000L, field(rec, "A"));
        assertEquals(2, field(rec, "B"));
        assertEquals(new BigDecimal("1.5"), field(rec, "C"));
    }

    @Test
    void badValuesAreNullAndDoNotEndTheFlow() throws IOException {
        Path fmt = format("A,INTEGER,false\nB,DECIMAL,false\nC,TIMESTAMP,false\nD,DATE,false\nE,BOOLEAN,false\n");
        RecordParser p = ParserFactory.delimited(",", fmt.toString());

        // A bad DECIMAL used to throw NumberFormatException out of parseRecord.
        RecordCapsule rec = assertDoesNotThrow(() -> p.parseRecord("x,abc,yesterday,2026-13-45,maybe"));

        for (String f : List.of("A", "B", "C", "D", "E")) {
            assertNull(field(rec, f), f);
        }
    }

    @Test
    void moreTypesAreConverted() throws IOException {
        Path fmt = format("A,DOUBLE,false\nB,NUMERIC,false\nC,DATE,false\nD,TIMESTAMP,false\nE,BOOLEAN,false\nF,SMALLINT,false\n");
        RecordParser p = ParserFactory.delimited(",", fmt.toString());

        RecordCapsule rec = p.parseRecord("2.5,10.25,2026-12-09,2026-12-09-10.30.00,TRUE,7");

        assertEquals(2.5d, field(rec, "A"));
        assertEquals(new BigDecimal("10.25"), field(rec, "B"));
        assertEquals(java.sql.Date.valueOf("2026-12-09"), field(rec, "C"));
        assertEquals(java.sql.Timestamp.valueOf("2026-12-09 10:30:00"), field(rec, "D"));
        assertEquals(true, field(rec, "E"));
        assertEquals(7, field(rec, "F"));
    }

    @Test
    void aFractionInAnIntegerFieldIsDroppedAndTheFieldStaysInteger() throws IOException {
        Path fmt = format("A,INTEGER,false\n");
        LayoutRecordParser p = (LayoutRecordParser) ParserFactory.delimited(",", fmt.toString());

        // ".5" used to switch the field to FLOAT for every later record.
        assertEquals(0, field(p.parseRecord(".5"), "A"));
        assertEquals(1, field(p.parseRecord("1.5"), "A"));
        assertEquals(Types.INTEGER, p.getFields().get(0).getType());
    }

    @Test
    void theFixedFormatParserConvertsTheSameTypes() throws IOException {
        Path fmt = format("A,BIGINT,false,1,11\nB,TIMESTAMP,false,12,19\nC,INTEGER,false,31,1\n");
        RecordParser p = ParserFactory.fixedFormat(fmt.toString());

        RecordCapsule rec = p.parseRecord("123456789012026-12-09 10:30:00.");

        assertEquals(12345678901L, field(rec, "A"));
        assertEquals(java.sql.Timestamp.valueOf("2026-12-09 10:30:00"), field(rec, "B"));
        assertNull(field(rec, "C"), "a lone . is null");
    }

    @Test
    void delimiterParserAppliesTheFormatFileLayout() throws IOException {
        Path fmt = format("ID,INTEGER,true\nNAME,VARCHAR,false\nSCORE,DECIMAL,false\n");
        RecordParser p = ParserFactory.delimited("|", fmt.toString());

        RecordCapsule rec = p.parseRecord("7| Ann |1.5");

        assertEquals(7, field(rec, "ID"));
        assertEquals("Ann", field(rec, "NAME"), "text values are trimmed");
        assertEquals(new BigDecimal("1.5"), field(rec, "SCORE"), "DECIMAL keeps every digit");
        assertEquals("7", rec.getKeyString(), "ID is the key");
        assertEquals(Types.INTEGER, rec.getField("ID").getMetaData("type"));
    }

    @Test
    void typesThatUsedToBeUnknownAreRecognized() throws IOException {
        Path fmt = format("ID,BIGINT,true\nRATE,FLOAT,false\nAT,TIME,false\nCODE,7,false\n");
        RecordParser p = ParserFactory.delimited("|", fmt.toString());

        RecordCapsule rec = p.parseRecord("12345678901|2.5|12:30:00|x");

        assertEquals(Types.BIGINT, rec.getField("ID").getMetaData("type"));
        assertEquals(12345678901L, field(rec, "ID"), "BIGINT values are numbers");
        assertEquals(2.5f, field(rec, "RATE"));
        assertEquals(java.sql.Time.valueOf("12:30:00"), field(rec, "AT"));
        assertEquals(Types.REAL, rec.getField("CODE").getMetaData("type"), "a number is a type code");
    }

    @Test
    void aBadFloatIsReadAsNull() throws IOException {
        Path fmt = format("RATE,FLOAT,false\n");
        RecordParser p = ParserFactory.delimited("|", fmt.toString());

        assertNull(field(p.parseRecord("abc"), "RATE"));
    }

    @Test
    void anUnknownTypeIsStillReadAsText() throws IOException {
        Path fmt = format("ID,intger,false\n");
        RecordParser p = ParserFactory.delimited("|", fmt.toString());

        RecordCapsule rec = p.parseRecord("7");

        assertEquals("7", field(rec, "ID"));
        assertEquals(Types.OTHER, rec.getField("ID").getMetaData("type"));
    }

    @Test
    void theLayoutComesFromTheFormatFile() throws IOException {
        Path fmt = format("ID,INTEGER,true\nNAME,VARCHAR,false\n");
        LayoutRecordParser p = (LayoutRecordParser) ParserFactory.delimited("|", fmt.toString());

        assertEquals(List.of("ID", "NAME"), p.getFields().stream().map(f -> f.getName()).toList());
        assertTrue(p.getFields().get(0).isKey());
        assertFalse(p.getFields().get(1).isKey());
        assertThrows(UnsupportedOperationException.class, () -> p.getFields().clear());

        RecordCapsule rec = p.parseRecord("7|Ann");
        assertEquals(true, rec.getField("ID").getMetaData("isKey"));
        assertEquals(false, rec.getField("NAME").getMetaData("isKey"));
    }

    @Test
    void withoutAFormatFileNoFieldIsAKey() {
        RecordParser p = ParserFactory.delimited("|", null);

        RecordCapsule rec = p.parseRecord("7|Ann");

        assertEquals("", rec.getKeyString());
        assertFalse(rec.isKey("FIELD1"));
    }

    @Test
    void dummyFieldsInTheLayoutAreSkipped() throws IOException {
        Path fmt = format("ID,INTEGER,false\ndummy1,VARCHAR,false\nNAME,VARCHAR,false\n");
        RecordParser p = ParserFactory.delimited("|", fmt.toString());

        assertEquals(Map.of("ID", 1, "NAME", "x"), fields(p.parseRecord("1|ignored|x")));
    }

    @Test
    void aShortLineReadsMissingFieldsAsNull() throws IOException {
        Path fmt = format("A,VARCHAR,false\nB,VARCHAR,false\nC,VARCHAR,false\n");
        RecordParser pipe = ParserFactory.delimited("|", fmt.toString());
        RecordParser comma = ParserFactory.delimited(",", fmt.toString());

        RecordCapsule shortLine = assertDoesNotThrow(() -> pipe.parseRecord("a|b"));
        RecordCapsule trailingEmpty = assertDoesNotThrow(() -> comma.parseRecord("a,b,"));

        assertNull(field(shortLine, "C"));
        assertNull(field(trailingEmpty, "C"));
    }

    // ---- FixedFormatParser --------------------------------------------------------

    @Test
    void fixedFormatParserCutsFieldsByPosition() throws IOException {
        Path fmt = format("ID,INTEGER,true,1,3\nNAME,VARCHAR,false,4,6\nAMT,DECIMAL,false,10,5\n");
        RecordParser p = ParserFactory.fixedFormat(fmt.toString());

        RecordCapsule rec = p.parseRecord("042Ann   12.50 ");

        assertEquals(42, field(rec, "ID"));
        assertEquals("Ann", field(rec, "NAME"));
        assertEquals(new BigDecimal("12.50"), field(rec, "AMT"));
    }

    @Test
    void aShortFormatLineIsAnErrorInsteadOfShiftingLaterFields() throws IOException {
        // NAME,VARCHAR (no is-key) used to be dropped, so SCORE read NAME's column.
        Path fmt = format("ID,INTEGER,true\nNAME,VARCHAR\nSCORE,DECIMAL,false\n");

        assertNull(ParserFactory.delimited("|", fmt.toString()));
    }

    @Test
    void aFormatLineNeedsThreeOrFiveValues() throws IOException {
        assertNull(ParserFactory.delimited("|", format("ID,INTEGER,true,1\n").toString()));
        assertNull(ParserFactory.fixedFormat(format("ID,INTEGER,true,1,3,9\n").toString()));
        assertNull(ParserFactory.delimited("|", format(",INTEGER,true\n").toString()), "a field needs a name");
    }

    @Test
    void isKeyMustBeTrueOrFalse() throws IOException {
        // "yes" used to mean false, silently.
        assertNull(ParserFactory.delimited("|", format("ID,INTEGER,yes\n").toString()));
        LayoutRecordParser p = ParserFactory.delimited("|", format("ID,INTEGER,TRUE\nNAME,VARCHAR,False\n").toString());
        assertTrue(p.getFields().get(0).isKey());
        assertFalse(p.getFields().get(1).isKey());
    }

    @Test
    void commentsAndBlankLinesDoNotCountAsFields() throws IOException {
        Path fmt = format("# the orders layout\n\nID,INTEGER,true\n  # quantity next\nQTY,INTEGER,false\n");
        LayoutRecordParser p = ParserFactory.delimited("|", fmt.toString());

        assertEquals(2, p.getFields().size());
        assertEquals(Map.of("ID", 7, "QTY", 3), fields(p.parseRecord("7|3")));
    }

    @Test
    void duplicateNamesAreAllowedWithAWarning() throws IOException {
        Path fmt = format("ID,INTEGER,true\nID,VARCHAR,false\n");

        assertEquals(2, ParserFactory.delimited("|", fmt.toString()).getFields().size());
    }

    @Test
    void aFixedFormatParserNeedsAFormatFile() {
        assertNull(ParserFactory.fixedFormat(null));
        assertNull(ParserFactory.fixedFormat(" "));
    }

    @Test
    void aBlankFormatFileMeansNoLayoutForADelimitedParser() {
        assertTrue(ParserFactory.delimited("|", "").getFields().isEmpty());
        assertTrue(ParserFactory.delimited(null, null).getFields().isEmpty());
    }

    @Test
    void aFixedFormatLineWithoutStartAndLengthIsRejected() throws IOException {
        // It used to make a parser that threw StringIndexOutOfBoundsException on the first record.
        Path fmt = format("ID,INTEGER,true,1,3\nNAME,VARCHAR,false\n");

        assertNull(ParserFactory.fixedFormat(fmt.toString()));
    }

    @Test
    void aFixedFormatStartOrLengthBelowOneIsRejected() throws IOException {
        assertNull(ParserFactory.fixedFormat(format("ID,INTEGER,true,0,3\n").toString()));
        assertNull(ParserFactory.fixedFormat(format("ID,INTEGER,true,1,0\n").toString()));
    }

    @Test
    void aStartOrLengthThatIsNotANumberIsRejected() throws IOException {
        Path fmt = format("ID,INTEGER,true,one,3\n");

        assertNull(ParserFactory.fixedFormat(fmt.toString()));
        assertNull(ParserFactory.delimited("|", fmt.toString()));
    }

    @Test
    void spacesAroundStartAndLengthAreAllowed() throws IOException {
        Path fmt = format("ID,INTEGER,false, 1, 3\nNAME,VARCHAR,false, 4 , 3\n");
        RecordParser p = ParserFactory.fixedFormat(fmt.toString());

        assertEquals("Ann", field(p.parseRecord("042Ann"), "NAME"));
    }

    @Test
    void aDelimitedParserDoesNotNeedStartAndLength() throws IOException {
        Path fmt = format("ID,INTEGER,true\nNAME,VARCHAR,false,4,6\n");

        assertNotNull(ParserFactory.delimited("|", fmt.toString()));
    }

    @Test
    void aFieldCutShortByTheEndOfTheLineKeepsWhatIsThere() throws IOException {
        Path fmt = format("ID,INTEGER,false,1,3\nNAME,VARCHAR,false,4,6\nCODE,VARCHAR,false,10,2\n");
        RecordParser p = ParserFactory.fixedFormat(fmt.toString());

        // The padding after "Ann" was stripped; NAME used to be null.
        RecordCapsule rec = p.parseRecord("042Ann");

        assertEquals("Ann", field(rec, "NAME"));
        assertNull(field(rec, "CODE"), "a field starting after the end of the line");
    }

    @Test
    void aBlankLineGivesNoRecord() throws IOException {
        RecordParser fixed = ParserFactory.fixedFormat(format("ID,INTEGER,false,1,3\n").toString());
        RecordParser delimited = ParserFactory.delimited("|", null);

        assertNull(fixed.parseRecord(""));
        assertNull(fixed.parseRecord("   "));
        assertNull(delimited.parseRecord("   "));
    }

    @Test
    void fixedFormatDummyFieldsAreSkippedAndMetadataIsSet() throws IOException {
        Path fmt = format("ID,INTEGER,true,1,3\ndummy1,VARCHAR,false,4,2\nNAME,VARCHAR,false,6,3\n");
        RecordParser p = ParserFactory.fixedFormat(fmt.toString());

        RecordCapsule rec = p.parseRecord("042xxAnn");

        assertEquals(Map.of("ID", 42, "NAME", "Ann"), fields(rec));
        assertEquals(Types.INTEGER, rec.getField("ID").getMetaData("type"));
        assertEquals(3, rec.getField("NAME").getMetaData("length"));
        assertEquals(3, rec.getField("NAME").getMetaData("position"));
        assertEquals(true, rec.getField("ID").getMetaData("isKey"));
        assertEquals("42", rec.getKeyString());
    }

    @Test
    void fixedFormatParserReadsAFieldEndingAtTheEndOfTheLine() throws IOException {
        Path fmt = format("ID,INTEGER,false,1,3\nNAME,VARCHAR,false,4,3\n");
        RecordParser p = ParserFactory.fixedFormat(fmt.toString());

        assertEquals("Ann", field(p.parseRecord("042Ann"), "NAME"));
    }

    @Test
    void fixedFormatParserKeepsLargeIntegersExact() throws IOException {
        Path fmt = format("N,INTEGER,false,1,9\nX,VARCHAR,false,10,1\n");
        RecordParser p = ParserFactory.fixedFormat(fmt.toString());

        assertEquals(123456789, field(p.parseRecord("123456789x "), "N"));
    }

    @Test
    void decimalValuesKeepAllTheirDigits() throws IOException {
        Path delimFmt = format("AMT,DECIMAL,false\n");
        RecordParser delim = ParserFactory.delimited("|", delimFmt.toString());

        Object amt = field(delim.parseRecord("1234567.89"), "AMT");

        assertEquals(0, new BigDecimal("1234567.89").compareTo(new BigDecimal(amt.toString())), "got " + amt);
    }

    // ---- ParserFactory --------------------------------------------------------------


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

    @Test
    void xmlNodeParserHandlesANodeWithoutAName() throws Exception {
        assertDoesNotThrow(() -> new XMLNodeParser().parseRecord(element("<item><id>1</id></item>")));
    }
}
