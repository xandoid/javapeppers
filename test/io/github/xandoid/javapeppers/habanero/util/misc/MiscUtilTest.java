package io.github.xandoid.javapeppers.habanero.util.misc;

import io.github.xandoid.javapeppers.testsupport.ClasspathFile;
import io.github.xandoid.javapeppers.testsupport.ClasspathProperties;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MiscUtilTest {

    private static Properties props(String... kv) {
        Properties p = new Properties();
        for (int i = 0; i < kv.length; i += 2) {
            p.setProperty(kv[i], kv[i + 1]);
        }
        return p;
    }

    // ---- strings and tokens ---------------------------------------------------------

    @Test
    void maskIfSensitiveHidesCredentials() {
        assertEquals("********", MiscUtil.maskIfSensitive("db.pwd", "s3cret"));
        assertEquals("********", MiscUtil.maskIfSensitive("API_TOKEN", "abc"));
        assertEquals("localhost", MiscUtil.maskIfSensitive("db.host", "localhost"));
        assertNull(MiscUtil.maskIfSensitive("pwd", null));
    }

    @Test
    void stringToListSplitsAndTrims() {
        assertEquals(List.of("a", "b", "c"), MiscUtil.StringToList("a| b |c", "|"));
    }

    @Test
    void stringToListReturnsAnEmptyListForNoValues() {
        assertEquals(List.of(), MiscUtil.StringToList("", "|"));
        assertEquals(List.of(), MiscUtil.StringToList("||", "|"));
    }

    @Test
    void replaceTokenReplacesEveryOccurrence() {
        assertEquals("Dear Ann, bye Ann", MiscUtil.replaceToken("Dear @N@, bye @N@", "@N@", "Ann"));
        assertEquals("unchanged", MiscUtil.replaceToken("unchanged", "@N@", "Ann"));
    }

    @Test
    void replaceTokenTreatsTokenAndValueLiterally() {
        assertEquals("total: $5", assertDoesNotThrow(() -> MiscUtil.replaceToken("total: X", "X", "$5")));
        assertEquals("v1-0", MiscUtil.replaceToken("v1.0", ".", "-"));
        assertEquals("abc", MiscUtil.replaceToken("abc", ".", "-"), "only a literal . should match");
    }

    @Test
    void mapStringReplacesPercentTokensFromProperties() {
        Properties p = props("dir", "/data", "name", "report");

        assertEquals("/data/report.txt", MiscUtil.mapString(p, "%dir%/%name%.txt", "%"));
    }

    @Test
    void mapStringWithoutPropertiesLeavesTheTextAlone() {
        assertEquals("%dir%/out.txt", MiscUtil.mapString(null, "%dir%/out.txt", "%"));
    }

    @Test
    void mapStringLeavesSqlAlone() {
        // A SELECT is passed through untouched, so LIKE '%x%' patterns survive.
        assertEquals("SELECT * FROM T WHERE N LIKE '%dir%'", MiscUtil.mapString(props("dir", "/data"),
                "SELECT * FROM T WHERE N LIKE '%dir%'", "%"));
    }

    @Test
    void mapStringOnlyReplacesKnownPercentTokens() {
        Properties p = props("name", "report", "b", "X");

        assertEquals("report_50%.txt", MiscUtil.mapString(p, "%name%_50%.txt", "%"));
        assertEquals("%unknown%/report", MiscUtil.mapString(p, "%unknown%/%name%", "%"));
        assertEquals("a%b", MiscUtil.mapString(p, "a%b", "%"), "b is not wrapped in %, so it isn't a token");
    }

    // ---- encodings ------------------------------------------------------------------

    @Test
    void b64StringRoundTrips() {
        String encoded = MiscUtil.encodeB64String("s3cret!");

        assertEquals("s3cret!", MiscUtil.decodeB64String(encoded));
    }

    @Test
    void decodeSimpleB64StringDecodesUrlSafeBase64() {
        String encoded = Base64.getUrlEncoder().encodeToString("hello world".getBytes(StandardCharsets.UTF_8));

        assertEquals("hello world", MiscUtil.decodeSimpleB64String(encoded));
    }

    @Test
    void hexBytesRoundTrip() {
        byte[] raw = {0, 1, (byte) 0xAB, 0x7F};

        byte[] hex = MiscUtil.encodeHexBytes(raw);

        assertEquals("0001ab7f", new String(hex, StandardCharsets.US_ASCII));
        assertArrayEquals(raw, MiscUtil.decodeHexBytes(hex));
    }

    // ---- types and names --------------------------------------------------------------

    @Test
    void getSqlTypeMapsCommonTypeNames() {
        assertEquals(Types.CHAR, MiscUtil.getSQLType("varchar"));
        assertEquals(Types.INTEGER, MiscUtil.getSQLType("SMALLINT"));
        assertEquals(Types.DECIMAL, MiscUtil.getSQLType("Decimal"));
        assertEquals(Types.TIMESTAMP, MiscUtil.getSQLType("timestamp"));
        assertEquals(Types.OTHER, MiscUtil.getSQLType("intger"));
        assertEquals(Types.OTHER, MiscUtil.getSQLType(null));
    }

    @Test
    void sqlTypeKnowsEveryJdbcTypeName() {
        for (java.sql.JDBCType t : java.sql.JDBCType.values()) {
            if (!java.util.Set.of("CHAR", "VARCHAR", "SMALLINT").contains(t.getName())) {
                assertEquals(t.getVendorTypeNumber(), MiscUtil.sqlType(t.getName().toLowerCase()).getAsInt(), t.getName());
            }
        }
        assertEquals(Types.BLOB, MiscUtil.getSQLType("blob"));
        assertEquals(Types.BIGINT, MiscUtil.getSQLType("BigInt"));
        assertEquals(Types.LONGVARCHAR, MiscUtil.getSQLType("long varchar"));
        assertEquals(Types.TIMESTAMP_WITH_TIMEZONE, MiscUtil.getSQLType("timestamp with timezone"));
    }

    @Test
    void sqlTypeKnowsCommonDatabaseNamesAndCodes() {
        assertEquals(Types.CHAR, MiscUtil.getSQLType("varchar2"));
        assertEquals(Types.NUMERIC, MiscUtil.getSQLType("NUMBER"));
        assertEquals(Types.TIMESTAMP, MiscUtil.getSQLType("datetime"));
        assertEquals(Types.INTEGER, MiscUtil.getSQLType(" int "));
        assertEquals(Types.REAL, MiscUtil.getSQLType("7"));
        assertEquals(-101, MiscUtil.getSQLType("-101"));
    }

    @Test
    void sqlTypeIsEmptyForUnknownNames() {
        assertTrue(MiscUtil.sqlType("intger").isEmpty());
        assertTrue(MiscUtil.sqlType("").isEmpty());
        assertTrue(MiscUtil.sqlType(null).isEmpty());
        assertTrue(MiscUtil.sqlType("99999999999").isEmpty());
    }

    @Test
    void getBaseClassNameDropsThePackage() {
        assertEquals("ArrayList", MiscUtil.getBaseClassName(new ArrayList<>()));
        assertNull(MiscUtil.getBaseClassName(null));
    }

    // ---- classpath files --------------------------------------------------------------

    @Test
    void fileToStringJoinsTrimmedLinesWithSpaces() {
        try (ClasspathFile f = ClasspathFile.write(".sql", "  SELECT *\n  FROM T\n")) {
            assertEquals("SELECT * FROM T ", MiscUtil.fileToString(f.name()));
        }
    }

    @Test
    void fileToArrayListReturnsTrimmedLines() {
        try (ClasspathFile f = ClasspathFile.write(".txt", " a \nb\n")) {
            assertEquals(List.of("a", "b"), MiscUtil.fileToArrayList(f.name(), 2));
        }
    }

    @Test
    void missingClasspathFilesGiveNull() {
        assertNull(MiscUtil.fileToString("no-such-file.txt"));
        assertNull(MiscUtil.fileToArrayList("no-such-file.txt", 1));
        assertNull(MiscUtil.loadXMLPropertiesFile("no-such-file.xml"));
    }

    @Test
    void loadXmlPropertiesFileReadsTheClasspathFile() {
        try (ClasspathProperties f = ClasspathProperties.write("k", "v")) {
            assertEquals("v", MiscUtil.loadXMLPropertiesFile(f.name()).getProperty("k"));
        }
    }

    // ---- console input ----------------------------------------------------------------

    @Test
    void consoleInputSkipsBlankLines() {
        ByteArrayInputStream in = new ByteArrayInputStream("\n\nalice\n".getBytes(StandardCharsets.UTF_8));

        assertEquals("alice", MiscUtil.getConsoleInput(in, null));
    }

    // ---- IMEI helpers -----------------------------------------------------------------

    @Test
    void validatesImeiCheckDigits() {
        // 490154203237518 is a well-known valid IMEI.
        assertEquals(8, MiscUtil.calcLuhnCheckDigit("49015420323751"));
        assertTrue(MiscUtil.validateIMEI("490154203237518"));
        assertFalse(MiscUtil.validateIMEI("490154203237519"));
        assertFalse(MiscUtil.validateIMEI("12345"));
    }

    @Test
    void hashImeiIsAStableSha256Hex() {
        String h = MiscUtil.hashIMEI("490154203237518");

        assertEquals(64, h.length());
        assertEquals(h, MiscUtil.hashIMEI("490154203237518"));
    }

    @Test
    void buildPathFromHashMakesANestedDirectoryPath() {
        assertEquals("B1/C2/D3/E4/F5/ABCDEFG", MiscUtil.buildPathFromHash("ABCDEFG", "linux"));
        assertEquals("B1\\C2\\D3\\E4\\F5\\ABCDEFG", MiscUtil.buildPathFromHash("ABCDEFG", "windows"));
    }

    // ---- dates ------------------------------------------------------------------------

    @Test
    void dateStringsUseIsoDates() {
        assertEquals(LocalDate.now().toString(), MiscUtil.getCurrentDateString());
        assertEquals(LocalDate.now().plusDays(3).toString(), MiscUtil.getOffsetDateString(3));
        assertTrue(MiscUtil.getCurrentTimeString().matches("\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}"));
    }
}
