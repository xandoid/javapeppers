package com.codeondemand.javapeppers.aleppo.action;

import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.aleppo.testsupport.TestDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.field;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * ExecutePreparedStatement looks values up with a LIKE query: each listed
 * field is bound as %value%, and the first two columns of the first row fill
 * two output fields (only if the first is still empty). Further matches go
 * into an "extra" field.
 */
class ExecutePreparedStatementTest {

    private TestDatabase db;

    @BeforeEach
    void database() throws SQLException {
        db = new TestDatabase().sql("""
                CREATE TABLE PEOPLE (CODE VARCHAR(5), NAME VARCHAR(20));
                INSERT INTO PEOPLE VALUES ('A1', 'alice');
                INSERT INTO PEOPLE VALUES ('A2', 'alicia');
                INSERT INTO PEOPLE VALUES ('B1', 'bob')
                """);
    }

    @AfterEach
    void closeDatabase() throws SQLException {
        db.close();
    }

    private ExecutePreparedStatement lookup(String... params) {
        ExecutePreparedStatement p = new ExecutePreparedStatement();
        p.setProperties(db.props("", "db.query", "SELECT CODE, NAME FROM PEOPLE WHERE NAME LIKE ? ORDER BY CODE"));
        p.initialize(params(params));
        return p;
    }

    private static RecordCapsule person(String name) {
        return record("WHO", name, "CODE", "", "FULL", "", "OTHER", "x");
    }

    @Test
    void fillsTheOutputFieldsFromTheFirstMatch() {
        RecordCapsule out = lookup("keypfx", "", "fields", "WHO", "output", "CODE|FULL").processRecord(person("bob"));

        assertEquals("B1", field(out, "CODE"));
        assertEquals("bob", field(out, "FULL"));
        assertEquals("", field(out, "extra"));
    }

    @Test
    void furtherMatchesGoIntoExtra() {
        RecordCapsule out = lookup("keypfx", "", "fields", "WHO", "output", "CODE|FULL").processRecord(person("ali"));

        assertEquals("A1", field(out, "CODE"));
        assertEquals("A2:alicia|", field(out, "extra"));
    }

    @Test
    void noMatchFillsUnknown() {
        RecordCapsule out = lookup("keypfx", "", "fields", "WHO", "output", "CODE|FULL").processRecord(person("zed"));

        assertEquals("UNKNOWN", field(out, "CODE"));
        assertEquals("UNKNOWN", field(out, "FULL"));
    }

    @Test
    void aRecordWhoseOutputIsAlreadyFilledIsNotLookedUp() {
        RecordCapsule rec = record("WHO", "bob", "CODE", "KEEP", "FULL", "");

        RecordCapsule out = lookup("keypfx", "", "fields", "WHO", "output", "CODE|FULL").processRecord(rec);

        assertEquals("KEEP", field(out, "CODE"));
        assertEquals("", field(out, "FULL"));
    }

    @Disabled("Bug: without a keypfx parameter the prefix is null, so the db.* properties "
            + "are looked up as \"nulldb.url\" and so on. No connection is made, and "
            + "processRecord() throws a NullPointerException.")
    @Test
    void worksWithoutAKeypfx() {
        ExecutePreparedStatement p = lookup("fields", "WHO", "output", "CODE|FULL");

        assertDoesNotThrow(() -> assertEquals("B1", field(p.processRecord(person("bob")), "CODE")));
    }
}
