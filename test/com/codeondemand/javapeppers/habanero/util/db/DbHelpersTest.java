package com.codeondemand.javapeppers.habanero.util.db;

import com.codeondemand.javapeppers.aleppo.testsupport.TestDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** DbUtil (metadata tables, timestamps) and DbAccessManager (a small connection pool). */
class DbHelpersTest {

    private TestDatabase db;

    @BeforeEach
    void database() throws SQLException {
        db = new TestDatabase().sql("CREATE TABLE T (ID INT, NAME VARCHAR(20), AMT DECIMAL(7,2))");
    }

    @AfterEach
    void closeDatabase() throws SQLException {
        db.close();
    }

    // ---- DbUtil metadata tables -------------------------------------------------------

    @Test
    void buildsTablesOfColumnTypesSizesAndNames() throws SQLException {
        try (Connection c = db.connect(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT * FROM T")) {
            var md = rs.getMetaData();

            assertEquals(Map.of("ID", Types.INTEGER, "NAME", Types.VARCHAR, "AMT", Types.DECIMAL), DbUtil.buildTypeTable(md));
            assertEquals(20, DbUtil.buildTypeSizeTable(md).get("NAME"));
            assertEquals(2, DbUtil.buildTypeScaleTable(md).get("AMT"));
            // The type name is whatever the driver reports; H2 spells VARCHAR this way.
            assertEquals("CHARACTER VARYING", DbUtil.buildTypeNameTable(md).get("NAME"));
        }
    }

    @Test
    void metadataTablesAreNullWithoutMetadata() {
        assertNull(DbUtil.buildTypeTable(null));
        assertNull(DbUtil.buildTypeNameTable(null));
    }

    // ---- DbUtil timestamps ------------------------------------------------------------

    @Test
    void parsesTimestampStrings() {
        assertEquals(Timestamp.valueOf("2024-03-15 10:20:30"), DbUtil.parseTimestampString("2024-03-15 10:20:30"));
        assertEquals(Timestamp.valueOf("2024-03-15 10:20:30"), DbUtil.parseTimestampString("2024-03-15-10.20.30.123456"),
                "DB2 style; fractional seconds are dropped");
        assertNull(DbUtil.parseTimestampString("not a time"));
    }

    @Test
    void createTimestampTakesAZeroBasedMonth() {
        // Like Calendar, month 2 is March.
        assertEquals(Timestamp.valueOf("2024-03-15 00:00:00"), DbUtil.createTimestampYMD(2024, 2, 15));
    }

    @Test
    void currentTimestampIsNow() {
        long diff = Math.abs(DbUtil.currentTimestamp().getTime() - Timestamp.valueOf(LocalDateTime.now()).getTime());

        assertTrue(diff < 5_000, "off by " + diff + " ms");
    }

    // ---- DbAccessManager --------------------------------------------------------------

    @Test
    void connectsWithTheGivenCredentials() throws SQLException {
        DbAccessManager m = new DbAccessManager(db.url(), 1, TestDatabase.USER, TestDatabase.PASSWORD);

        Connection c = m.getConnection();

        assertNotNull(c);
        assertFalse(c.isClosed());
        c.close();
    }

    @Test
    void aPoolOfTwoHandsOutBothConnections() throws SQLException {
        DbAccessManager m = new DbAccessManager(db.url(), 2, TestDatabase.USER, TestDatabase.PASSWORD);

        Connection first = m.getConnection();
        Connection second = m.getConnection();

        assertNotSame(first, second);
        first.close();
        second.close();
    }

    @Test
    void aBadPasswordGivesNoConnection() {
        assertNull(new DbAccessManager(db.url(), 1, TestDatabase.USER, "wrong").getConnection());
    }

    @Disabled("Bug: with no user or password (a properties file without db.uid or db.pwd), "
            + "getConnection() calls user.equals(\"\") on null and throws "
            + "NullPointerException instead of connecting without credentials.")
    @Test
    void connectsWithoutCredentials() throws SQLException {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1";
        DriverManager.getConnection(url).close(); // a database with no password

        Connection c = assertDoesNotThrow(() -> new DbAccessManager(url, 1, null, null).getConnection());

        assertNotNull(c);
        c.close();
    }

    @Disabled("Bug: DbAccessManager hands a connection back out even after the caller has "
            + "closed it, so the next getConnection() returns a closed connection.")
    @Test
    void aClosedConnectionIsNotHandedOutAgain() throws SQLException {
        DbAccessManager m = new DbAccessManager(db.url(), 1, TestDatabase.USER, TestDatabase.PASSWORD);
        m.getConnection().close();

        Connection next = m.getConnection();

        assertFalse(next.isClosed());
        next.close();
    }
}
