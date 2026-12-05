package com.codeondemand.javapeppers.aleppo.writer;

import com.codeondemand.javapeppers.aleppo.testsupport.TestDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DBRecordWriter inserts each record into a table: either with an insert it
 * builds from the first record's field names, or with a configured db.query.
 */
class DBRecordWriterTest {

    private TestDatabase db;

    @BeforeEach
    void database() throws SQLException {
        db = new TestDatabase().sql("CREATE TABLE PEOPLE (ID INT, NAME VARCHAR(20))");
    }

    @AfterEach
    void closeDatabase() throws SQLException {
        db.close();
    }

    private static DBRecordWriter writer(Properties props, String... params) {
        DBRecordWriter w = new DBRecordWriter();
        w.setPmap(params(params));
        w.setProperties(props);
        return w;
    }

    private Properties tableProps(String keypfx) {
        return db.props(keypfx, "db.schema", "PUBLIC", "db.table", "PEOPLE");
    }

    @Test
    void insertsEachRecordUsingItsFieldNamesAsColumns() throws SQLException {
        DBRecordWriter w = writer(tableProps(""));

        assertTrue(w.write(record("ID", 1, "NAME", "alice")));
        assertTrue(w.write(record("ID", 2, "NAME", "bob")));
        assertTrue(w.close());

        assertEquals(List.of(Map.of("ID", 1, "NAME", "alice"), Map.of("ID", 2, "NAME", "bob")),
                db.rows("SELECT ID, NAME FROM PEOPLE ORDER BY ID"));
    }

    @Test
    void fieldsCanBeASubsetOfTheColumns() throws SQLException {
        DBRecordWriter w = writer(tableProps(""));

        assertTrue(w.write(record("NAME", "carol")));
        w.close();

        assertEquals(List.of(Map.of("NAME", "carol")), db.rows("SELECT NAME FROM PEOPLE"));
    }

    @Test
    void aConfiguredQueryIsUsedWithFieldsBoundInOrder() throws SQLException {
        Properties props = db.props("", "db.query", "INSERT INTO PEOPLE (NAME, ID) VALUES (?, ?)");
        DBRecordWriter w = writer(props);

        assertTrue(w.write(record("WHO", "dave", "N", 4)));
        w.close();

        assertEquals(List.of(Map.of("ID", 4, "NAME", "dave")), db.rows("SELECT ID, NAME FROM PEOPLE"));
    }

    @Test
    void keypfxSelectsPrefixedDbProperties() throws SQLException {
        DBRecordWriter w = writer(tableProps("out."), "keypfx", "out.");

        assertTrue(w.write(record("ID", 1, "NAME", "alice")));
        w.close();

        assertEquals(1, db.rows("SELECT * FROM PEOPLE").size());
    }

    @Test
    void anEncryptedPasswordIsDecoded() throws SQLException {
        Properties props = tableProps("");
        props.setProperty("db.pwd", TestDatabase.encoded(TestDatabase.PASSWORD));
        props.setProperty("db.encrypted.pwd", "true");
        DBRecordWriter w = writer(props);

        assertTrue(w.write(record("ID", 1, "NAME", "alice")));
        w.close();

        assertEquals(1, db.rows("SELECT * FROM PEOPLE").size());
    }

    @Test
    void onlyRecordCapsulesAreWritten() {
        DBRecordWriter w = writer(tableProps(""));

        assertFalse(w.write("1|alice"));
        assertFalse(w.write(null));
        w.close();
    }

    @Test
    void aFailedInsertReturnsFalse() throws SQLException {
        db.sql("ALTER TABLE PEOPLE ALTER COLUMN ID SET NOT NULL");
        DBRecordWriter w = writer(tableProps(""));

        assertTrue(w.write(record("ID", 1, "NAME", "alice")));
        assertFalse(w.write(record("ID", null, "NAME", "nobody")));
        w.close();

        assertEquals(1, db.rows("SELECT * FROM PEOPLE").size());
    }

    @Disabled("Bug: reset() reconnects but keeps the insert statement prepared on the old, "
            + "now closed, connection, so every write after a reset fails.")
    @Test
    void resetReconnectsAndKeepsWriting() throws SQLException {
        DBRecordWriter w = writer(tableProps(""));
        w.write(record("ID", 1, "NAME", "alice"));

        assertTrue(w.reset());
        assertTrue(w.write(record("ID", 2, "NAME", "bob")));
        w.close();

        assertEquals(2, db.rows("SELECT * FROM PEOPLE").size());
    }

    @Disabled("Bug: if the database can't be reached (here, a wrong password), the first "
            + "write() throws a NullPointerException, because there is no column type "
            + "table to build the insert from, instead of returning false.")
    @Test
    void writesFailWithoutThrowingWhenTheDatabaseCantBeReached() {
        Properties props = tableProps("");
        props.setProperty("db.pwd", "wrong");
        DBRecordWriter w = writer(props);

        assertDoesNotThrow(() -> assertFalse(w.write(record("ID", 1, "NAME", "alice"))));
    }

    @Disabled("Bug: when the first record has a field the table doesn't have, building "
            + "the insert unboxes a missing column type and throws a "
            + "NullPointerException instead of reporting the failed write.")
    @Test
    void aFieldTheTableLacksFailsTheWriteWithoutThrowing() {
        DBRecordWriter w = writer(tableProps(""));

        assertDoesNotThrow(() -> assertFalse(w.write(record("ID", 1, "NICKNAME", "al"))));
        w.close();
    }
}
