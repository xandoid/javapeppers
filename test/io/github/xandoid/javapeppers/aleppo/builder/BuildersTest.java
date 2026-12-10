package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.testsupport.TestDatabase;
import com.itextpdf.text.Document;
import org.junit.jupiter.api.Test;

import javax.json.Json;
import javax.json.JsonObject;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The record builders turn a RecordCapsule into what a writer writes. */
class BuildersTest {

    /** A field with the type metadata a database reader or format-file parser attaches. */
    private static DataCapsule typed(String name, Object value, String typeName, int length) {
        DataCapsule dc = new DataCapsule(name, value);
        dc.setMetaData("typeName", typeName);
        dc.setMetaData("length", length);
        return dc;
    }

    // ---- NullBuilder ------------------------------------------------------------------

    @Test
    void nullBuilderPassesTheRecordThrough() {
        RecordCapsule rec = record("A", 1);

        assertSame(rec, new NullBuilder().buildRecord(rec));
        assertEquals("", new NullBuilder().buildHeader(rec));
    }

    // ---- DelimiterBuilder -------------------------------------------------------------

    @Test
    void delimiterBuilderStartsWithoutADelimiterSetting() {
        // The setting is optional; leaving it out used to fail the setup.
        DelimiterBuilder b = new DelimiterBuilder("|");

        assertTrue(b.initialize(params()));
        assertEquals("a|1", b.buildRecord(record("A", "a", "B", 1)).toString().strip());
    }

    @Test
    void delimiterBuilderJoinsTrimmedValuesOnALine() {
        DelimiterBuilder b = new DelimiterBuilder(",");

        assertEquals("a,1,\n", b.buildRecord(record("A", " a ", "N", 1, "X", null)));
        assertEquals("A,N,X\n", b.buildHeader(record("A", " a ", "N", 1, "X", null)));
    }

    @Test
    void delimiterBuilderReturnsASingleFieldAsIs() {
        // One field is returned on its own, without a newline.
        assertEquals(" raw ", new DelimiterBuilder("|").buildRecord(record("A", " raw ")));
    }

    @Test
    void delimiterBuilderCanPrefixATimestamp() {
        DelimiterBuilder b = new DelimiterBuilder("|");
        b.initialize(params("delimiter", "|", "timestamp", "true"));

        assertTrue(((String) b.buildHeader(record("A", 1, "B", 2))).startsWith("timestamp|A|B"));
        assertTrue(((String) b.buildRecord(record("A", 1, "B", 2))).matches("\\S.*1\\|2\\n"));
    }

    // ---- FixedFormatBuilder -----------------------------------------------------------

    @Test
    void fixedFormatBuilderPadsAndTruncatesToEachFieldsLength() {
        RecordCapsule rec = new RecordCapsule("record", null);
        rec.addDataCapsule(typed("ID", "7", "CHAR", 3), false);
        rec.addDataCapsule(typed("NAME", "Alexandra", "VARCHAR", 5), false);

        assertEquals("7  Alexa\n", new FixedFormatBuilder("\n").buildRecord(rec));
    }

    @Test
    void fixedFormatBuilderDefaultsToTenCharacters() {
        assertEquals("abc       |", new FixedFormatBuilder("|").buildRecord(record("A", "abc")));
    }

    @Test
    void buildersHandleNullValues() {
        RecordCapsule rec = record("A", "x", "B", null);
        JSONBuilder json = new JSONBuilder();
        json.initialize(params("fields", "A|B", "outputField", "JSON"));

        assertDoesNotThrow(() -> new FixedFormatBuilder("\n").buildRecord(rec));
        assertDoesNotThrow(() -> new XMLBuilder("row", false).buildRecord(rec));
        assertDoesNotThrow(() -> json.buildRecord(rec));
    }

    // ---- XMLBuilder -------------------------------------------------------------------

    private static org.w3c.dom.Element parse(String xml) throws Exception {
        return DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8))).getDocumentElement();
    }

    @Test
    void xmlBuilderWritesAnElementPerField() throws Exception {
        RecordCapsule rec = new RecordCapsule("record", null);
        rec.addDataCapsule(typed("NAME", "Ann", "VARCHAR", 20), false);

        String xml = (String) new XMLBuilder("person", true).buildRecord(rec);

        assertTrue(xml.startsWith("<?xml version=\"1.0\" encoding=\"utf-8\" ?>"));
        org.w3c.dom.Element person = parse(xml);
        org.w3c.dom.Element name = (org.w3c.dom.Element) person.getElementsByTagName("NAME").item(0);
        assertEquals("Ann", name.getTextContent());
        assertEquals("VARCHAR", name.getAttribute("typeName"), "metadata becomes attributes");
    }

    @Test
    void xmlBuilderEscapesValues() throws Exception {
        String xml = (String) new XMLBuilder("row", false).buildRecord(record("A", "fish & <chips>"));

        assertEquals("fish & <chips>", parse(xml).getElementsByTagName("A").item(0).getTextContent());
    }

    // ---- JSONBuilder ------------------------------------------------------------------

    @Test
    void jsonBuilderAddsAJsonFieldOfTheListedFields() {
        JSONBuilder b = new JSONBuilder();
        b.initialize(params("fields", "A|N", "outputField", "JSON"));
        RecordCapsule rec = record("A", "x", "N", 5, "OTHER", "y");

        RecordCapsule out = (RecordCapsule) b.buildRecord(rec);

        JsonObject json = Json.createReader(new StringReader((String) field(out, "JSON"))).readObject();
        assertEquals("x", json.getString("A"));
        assertEquals("5", json.getString("N"), "values are written as strings");
        assertEquals(2, json.size());
    }

    // ---- SpecificationBuilder ---------------------------------------------------------

    /** A record as a typed reader or parser produces it: ID (a key), NAME and AMT. */
    private static RecordCapsule typedRecord() {
        RecordCapsule rec = new RecordCapsule("record", null);
        DataCapsule id = typed("ID", 1, "INTEGER", 4);
        id.setMetaData("isKey", true);
        rec.addDataCapsule(id, true);
        rec.addDataCapsule(typed("NAME", "Ann", "VARCHAR", 10), false);
        rec.addDataCapsule(typed("AMT", new java.math.BigDecimal("12.50"), "DECIMAL", 8), false);
        return rec;
    }

    @Test
    void specificationBuilderWritesTheFormatFileTheParsersRead() {
        // name, type, is-key, start, length
        assertEquals("ID,INTEGER,true,1,4\nNAME,VARCHAR,false,5,10\nAMT,DECIMAL,false,15,8\n",
                new SpecificationBuilder(",").buildRecord(typedRecord()));
    }

    @Test
    void specificationBuilderTranslatesJavaTypesOfUntypedFields() {
        // Untyped fields carry their Java class name as typeName.
        assertEquals("N,INTEGER,false,1,10\nAMT,DECIMAL,false,11,10\nS,CHARACTER,false,21,10\n",
                new SpecificationBuilder(",").buildRecord(record("N", 5, "AMT", new java.math.BigDecimal("1.5"), "S", "x")));
    }

    @Test
    void aDelimitedRecordWithoutLengthsRoundTripsThroughFixedFormat(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws java.io.IOException {
        // A delimited parser records a length of -1 for fields without positions.
        java.nio.file.Path layout = java.nio.file.Files.writeString(dir.resolve("in.txt"), "ID,INTEGER,true\nNAME,VARCHAR,false\n");
        RecordCapsule original = io.github.xandoid.javapeppers.aleppo.parser.ParserFactory.delimited("|", layout.toString())
                .parseRecord("7|Ann");
        assertEquals(-1, original.getField("NAME").getMetaData("length"));

        // The spec used to say -1 (rejected by the fixed-format parser), and the builder threw.
        String spec = (String) new SpecificationBuilder(",").buildRecord(original);
        assertEquals("ID,INTEGER,true,1,10\nNAME,VARCHAR,false,11,10\n", spec);
        String line = assertDoesNotThrow(() -> (String) new FixedFormatBuilder("").buildRecord(original));
        assertEquals("7         Ann       ", line);

        RecordCapsule back = io.github.xandoid.javapeppers.aleppo.parser.ParserFactory
                .fixedFormat(java.nio.file.Files.writeString(dir.resolve("out.txt"), spec).toString())
                .parseRecord(line);
        assertEquals(7, field(back, "ID"));
        assertEquals("Ann", field(back, "NAME"));
    }

    @Test
    void aLengthThatIsNotANumberUsesTheDefault() {
        RecordCapsule rec = record("A", "x");
        rec.getField("A").setMetaData("length", "wide");

        assertEquals("A,CHARACTER,false,1,10\n", new SpecificationBuilder(",").buildRecord(rec));
        assertEquals("x         ", new FixedFormatBuilder("").buildRecord(rec));
    }

    @Test
    void specificationBuilderDefaultsToCommas() {
        assertEquals("A,CHARACTER,false,1,10\n", new SpecificationBuilder(null).buildRecord(record("A", "x")));
    }

    @Test
    void aSpecificationRoundTripsThroughTheFixedFormatParser(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws java.io.IOException {
        RecordCapsule original = typedRecord();
        java.nio.file.Path spec = java.nio.file.Files.writeString(dir.resolve("layout.txt"),
                (String) new SpecificationBuilder(",").buildRecord(original));
        String line = (String) new FixedFormatBuilder("").buildRecord(original);

        io.github.xandoid.javapeppers.aleppo.parser.RecordParser parser =
                io.github.xandoid.javapeppers.aleppo.parser.ParserFactory.fixedFormat(spec.toString());
        RecordCapsule back = parser.parseRecord(line);

        assertEquals(1, field(back, "ID"));
        assertEquals("Ann", field(back, "NAME"));
        assertEquals(new java.math.BigDecimal("12.50"), field(back, "AMT"));
        assertEquals("1", back.getKeyString(), "ID is still the key");
    }

    @Test
    void theSameSpecificationWorksForTheDelimitedParser(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
            throws java.io.IOException {
        java.nio.file.Path spec = java.nio.file.Files.writeString(dir.resolve("layout.txt"),
                (String) new SpecificationBuilder(",").buildRecord(typedRecord()));

        io.github.xandoid.javapeppers.aleppo.parser.RecordParser parser =
                io.github.xandoid.javapeppers.aleppo.parser.ParserFactory.delimited("|", spec.toString());
        RecordCapsule back = parser.parseRecord("1|Ann|12.50");

        assertEquals(1, field(back, "ID"));
        assertEquals("Ann", field(back, "NAME"));
        assertEquals(new java.math.BigDecimal("12.50"), field(back, "AMT"));
    }

    // ---- DDLBuilder -------------------------------------------------------------------

    /** Strips the leading "--DROP TABLE" comment line. */
    private static String createStatement(Object ddl) {
        return ((String) ddl).lines().filter(l -> !l.startsWith("--")).reduce("", (a, b) -> a + b + "\n");
    }

    @Test
    void ddlBuilderWritesACreateTableADatabaseAccepts() throws SQLException {
        RecordCapsule rec = new RecordCapsule("record", null);
        rec.addDataCapsule(typed("ID", 1, "INTEGER", 4), true);
        rec.addDataCapsule(typed("NAME", "Ann", "VARCHAR", 20), false);
        rec.addDataCapsule(typed("AMT", 1.5, "DECIMAL", 8), false);

        String ddl = (String) new DDLBuilder("PUBLIC", "PEOPLE").buildRecord(rec);

        assertTrue(ddl.startsWith("--DROP TABLE PUBLIC.PEOPLE;\nCREATE TABLE PUBLIC.PEOPLE("), ddl);
        try (TestDatabase db = new TestDatabase()) {
            db.sql(createStatement(ddl));
            db.sql("INSERT INTO PEOPLE VALUES (1, 'Ann', 1.5)");
            assertEquals(List.of(Map.of("ID", 1, "NAME", "Ann", "AMT", new java.math.BigDecimal("1.50"))),
                    db.rows("SELECT * FROM PEOPLE"));
        }
    }

    @Test
    void ddlBuilderSkipsAnUntypedFirstFieldCleanly() throws SQLException {
        RecordCapsule rec = new RecordCapsule("record", null);
        rec.addDataCapsule(new DataCapsule("NOTE", "untyped"), false);
        rec.addDataCapsule(typed("NAME", "Ann", "VARCHAR", 20), false);

        String ddl = (String) new DDLBuilder("PUBLIC", "PEOPLE").buildRecord(rec);

        try (TestDatabase db = new TestDatabase()) {
            assertDoesNotThrow(() -> db.sql(createStatement(ddl)), ddl);
        }
    }

    // ---- DocumentBuilder --------------------------------------------------------------

    @Test
    void documentBuilderReturnsABlankPdfDocument() {
        // A demonstration builder paired with PDFWriter: it ignores the record.
        assertInstanceOf(Document.class, new DocumentBuilder().buildRecord(record("A", 1)));
    }
}
