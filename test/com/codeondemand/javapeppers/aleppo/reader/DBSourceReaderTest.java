package com.codeondemand.javapeppers.aleppo.reader;

import com.codeondemand.javapeppers.aleppo.common.DataCapsule;
import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.aleppo.testsupport.TestDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.readAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DBSourceReader runs a query and returns each row as a record; the encrypted
 * variant takes a base64-encoded password, and XMLDataSourceReader returns
 * each row as an XML fragment.
 */
class DBSourceReaderTest {

    private TestDatabase db;

    @BeforeEach
    void database() throws SQLException {
        db = new TestDatabase().sql("""
                CREATE TABLE PEOPLE (ID INT PRIMARY KEY, NAME VARCHAR(20), SCORE DECIMAL(5,2));
                INSERT INTO PEOPLE VALUES (1, 'alice', 12.50);
                INSERT INTO PEOPLE VALUES (2, 'bob', NULL)
                """);
    }

    @AfterEach
    void closeDatabase() throws SQLException {
        db.close();
    }

    private static Map<String, Object> fields(Object record) {
        RecordCapsule rec = (RecordCapsule) record;
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < rec.getFieldCount(); i++) {
            m.put(rec.getField(i).getName(), rec.getField(i).getData());
        }
        return m;
    }

    private static <R extends DBSourceReader> R configured(R reader, Properties props, String... params) {
        reader.setProperties(props);
        reader.initialize(params(params));
        return reader;
    }

    // ---- DBSourceReader ---------------------------------------------------------

    @Test
    void readsEachRowOfTheQueryThenNull() throws SQLException {
        DBSourceReader reader = new DBSourceReader();
        try (Connection con = db.connect()) {
            assertTrue(reader.initialize(con, "SELECT ID, NAME FROM PEOPLE ORDER BY ID"));

            assertEquals(List.of(
                    Map.of("ID", 1, "NAME", "alice"),
                    Map.of("ID", 2, "NAME", "bob")), readAll(reader).stream().map(DBSourceReaderTest::fields).toList());
        }
    }

    @Test
    void aNullColumnReadsAsAnEmptyString() throws SQLException {
        DBSourceReader reader = new DBSourceReader();
        try (Connection con = db.connect()) {
            reader.initialize(con, "SELECT SCORE FROM PEOPLE WHERE ID = 2");

            assertEquals(Map.of("SCORE", ""), fields(reader.read()));
        }
    }

    @Test
    void eachFieldCarriesItsColumnTypeAsMetadata() throws SQLException {
        DBSourceReader reader = new DBSourceReader();
        try (Connection con = db.connect()) {
            reader.initialize(con, "SELECT SCORE FROM PEOPLE WHERE ID = 1");

            DataCapsule score = ((RecordCapsule) reader.read()).getField("SCORE");
            assertEquals(Types.DECIMAL, score.getMetaData("type"));
            assertEquals("DECIMAL", score.getMetaData("typeName"));
            assertEquals(5, score.getMetaData("length"));
            assertEquals(2, score.getMetaData("scale"));
        }
    }

    @Test
    void theHeaderNamesEveryColumn() throws SQLException {
        DBSourceReader reader = new DBSourceReader();
        try (Connection con = db.connect()) {
            reader.initialize(con, "SELECT ID, NAME FROM PEOPLE");

            RecordCapsule header = reader.getHeader();
            assertEquals(List.of("ID", "NAME"), List.of(header.getField(0).getName(), header.getField(1).getName()));
        }
    }

    @Test
    void canBeSetUpFromDbProperties() {
        DBSourceReader reader = configured(new DBSourceReader(),
                db.props("", "db.query", "SELECT NAME FROM PEOPLE ORDER BY ID"));

        assertEquals(List.of("alice", "bob"), readAll(reader).stream().map(r -> fields(r).get("NAME")).toList());
    }

    @Test
    void keypfxSelectsPrefixedDbProperties() {
        DBSourceReader reader = configured(new DBSourceReader(),
                db.props("src.", "db.query", "SELECT NAME FROM PEOPLE WHERE ID = 1"), "keypfx", "src.");

        assertEquals(List.of("alice"), readAll(reader).stream().map(r -> fields(r).get("NAME")).toList());
    }

    @Test
    void resetRunsTheQueryAgain() throws SQLException {
        DBSourceReader reader = new DBSourceReader();
        try (Connection con = db.connect()) {
            reader.initialize(con, "SELECT NAME FROM PEOPLE ORDER BY ID");
            readAll(reader);

            reader.reset();

            assertEquals(2, readAll(reader).size());
        }
    }

    @Test
    void aWrongPasswordReadsNothing() {
        Properties props = db.props("", "db.query", "SELECT NAME FROM PEOPLE");
        props.setProperty("db.pwd", "wrong");

        DBSourceReader reader = configured(new DBSourceReader(), props);

        assertEquals(List.of(), readAll(reader));
    }

    @Test
    void initializeFailsWithoutAConnection() {
        assertFalse(new DBSourceReader().initialize(null, "SELECT 1"));
    }

    @Disabled("Bug: field types are looked up by column name, but fields are named by "
            + "column label, so an aliased column (SELECT NAME AS WHO) loses its type "
            + "metadata and logs an error for every row.")
    @Test
    void anAliasedColumnKeepsItsTypeMetadata() throws SQLException {
        DBSourceReader reader = new DBSourceReader();
        try (Connection con = db.connect()) {
            reader.initialize(con, "SELECT NAME AS WHO FROM PEOPLE WHERE ID = 1");

            DataCapsule who = ((RecordCapsule) reader.read()).getField("WHO");
            assertEquals("alice", who.getData());
            assertEquals(Types.VARCHAR, who.getMetaData("type"));
        }
    }

    // ---- DBSourceReaderEncrypted ------------------------------------------------

    @Test
    void encryptedReaderDecodesABase64Password() {
        Properties props = db.props("", "db.query", "SELECT NAME FROM PEOPLE WHERE ID = 1");
        props.setProperty("db.pwd", TestDatabase.encoded(TestDatabase.PASSWORD));

        DBSourceReader reader = configured(new DBSourceReaderEncrypted(), props);

        assertEquals(List.of("alice"), readAll(reader).stream().map(r -> fields(r).get("NAME")).toList());
    }

    // ---- XMLDataSourceReader ----------------------------------------------------

    private static Element parse(String xml) throws Exception {
        Document doc = DocumentBuilderFactory.newInstance().newDocumentBuilder()
                .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
        return doc.getDocumentElement();
    }

    @Test
    void xmlReaderReturnsEachRowAsAnXmlFragment() throws Exception {
        DBSourceReader reader = configured(new XMLDataSourceReader(),
                db.props("", "db.query", "SELECT ID, NAME FROM PEOPLE ORDER BY ID"));

        List<Object> rows = readAll(reader);

        assertEquals(2, rows.size());
        Element row = parse((String) fields(rows.get(0)).get("data"));
        assertEquals("ROW", row.getTagName());
        assertEquals("0", row.getAttribute("rownum"));
        assertEquals("alice", ((Element) row.getElementsByTagName("NAME").item(0)).getAttribute("value"));
        assertEquals(String.valueOf(Types.VARCHAR), ((Element) row.getElementsByTagName("NAME").item(0)).getAttribute("type"));
    }

    @Test
    void xmlReaderCopiesKeyFieldsAndHonoursNames() {
        DBSourceReader reader = configured(new XMLDataSourceReader(),
                db.props("", "db.query", "SELECT ID, NAME FROM PEOPLE WHERE ID = 1"),
                "key_fields", "ID", "data_name", "XML", "rowtag", "PERSON");

        Map<String, Object> record = fields(reader.read());

        assertEquals(1, record.get("ID"));
        assertTrue(((String) record.get("XML")).startsWith("<PERSON rownum=\"0\">"));
    }

    @Disabled("Bug: column values are put into the XML attribute unescaped, so a value "
            + "containing \", & or < produces malformed XML.")
    @Test
    void xmlReaderEscapesValues() throws Exception {
        db.sql("INSERT INTO PEOPLE VALUES (3, 'a \"b\" & <c>', NULL)");
        DBSourceReader reader = configured(new XMLDataSourceReader(),
                db.props("", "db.query", "SELECT NAME FROM PEOPLE WHERE ID = 3"));

        Element row = parse((String) fields(reader.read()).get("data"));

        assertEquals("a \"b\" & <c>", ((Element) row.getElementsByTagName("NAME").item(0)).getAttribute("value"));
    }
}
