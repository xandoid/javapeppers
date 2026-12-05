package com.codeondemand.javapeppers.aleppo.process;

import com.codeondemand.javapeppers.aleppo.connector.RecordConnector;
import com.codeondemand.javapeppers.aleppo.testsupport.TestDatabase;
import com.codeondemand.javapeppers.habanero.util.misc.MiscUtil;
import com.codeondemand.javapeppers.testsupport.ClasspathProperties;
import com.codeondemand.javapeppers.testsupport.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Secret references in properties files and dataflow configs, end to end. */
class SecretsInConfigTest {

    @TempDir
    Path dir;

    @AfterEach
    void clearSystemProperties() {
        System.clearProperty("sict.db.pwd");
        System.clearProperty("sict.out");
    }

    // ---- properties files -------------------------------------------------------------

    @Test
    void loadedPropertiesFilesHaveTheirReferencesResolved() throws Exception {
        Path pwdFile = Files.writeString(dir.resolve("pwd"), "from-a-file\n");
        try (ClasspathProperties file = ClasspathProperties.write("db.pwd", "${file:" + pwdFile + "}", "db.uid", "svc")) {
            Properties p = MiscUtil.loadXMLPropertiesFile(file.name());

            assertEquals("from-a-file", p.getProperty("db.pwd"));
            assertEquals("svc", p.getProperty("db.uid"));
        }
    }

    @Test
    void aPropertiesFileWithAnUnresolvableReferenceDoesNotLoad() {
        try (ClasspathProperties file = ClasspathProperties.write("db.pwd", "${env:SICT_SURELY_UNSET}");
             LogCapture log = LogCapture.of("MiscUtil")) {
            assertNull(MiscUtil.loadXMLPropertiesFile(file.name()));
            String messages = String.join("\n", log.messages());
            assertTrue(messages.contains("No value for ${env:SICT_SURELY_UNSET}"), messages);
        }
    }

    // ---- a database load ----------------------------------------------------------------

    private static String dbConfig(String propsFile, Path in) {
        return """
                <dataflow>
                  <connector class="com.codeondemand.javapeppers.aleppo.connector.RecordConnector" file="%s">
                    <source class="com.codeondemand.javapeppers.aleppo.source.RecordSource">
                      <reader class="com.codeondemand.javapeppers.aleppo.reader.FileSourceReader" file="%s"/>
                      <parser class="com.codeondemand.javapeppers.aleppo.parser.DelimiterParser" delimiter=","/>
                    </source>
                    <destination>
                      <builder class="com.codeondemand.javapeppers.aleppo.builder.NullBuilder"/>
                      <writer class="com.codeondemand.javapeppers.aleppo.writer.DBRecordWriter"/>
                    </destination>
                  </connector>
                </dataflow>
                """.formatted(propsFile, in);
    }

    private void assertLoadsWith(String... dbSettings) throws Exception {
        Path in = Files.writeString(dir.resolve("in.csv"), "1,alice\n");
        try (TestDatabase db = new TestDatabase().sql("CREATE TABLE PEOPLE (ID INT, NAME VARCHAR(20))")) {
            String[] settings = new String[dbSettings.length + 2];
            settings[0] = "db.query";
            settings[1] = "INSERT INTO PEOPLE (ID, NAME) VALUES (?, ?)";
            System.arraycopy(dbSettings, 0, settings, 2, dbSettings.length);
            try (ClasspathProperties props = ClasspathProperties.write(db.props("", settings))) {
                ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(dbConfig(props.name(), in));
                assertTrue(new ProcessLauncher().process(connectors));
            }
            assertEquals(List.of(Map.of("ID", 1, "NAME", "alice")), db.rows("SELECT ID, NAME FROM PEOPLE"));
        }
    }

    @Test
    void aDatabasePasswordCanComeFromAReference() throws Exception {
        System.setProperty("sict.db.pwd", TestDatabase.PASSWORD);

        assertLoadsWith("db.pwd", "${sysprop:sict.db.pwd}");
    }

    @Test
    void aReferencedPasswordIsNotDecodedEvenIfFlaggedAsEncrypted() throws Exception {
        // An old config switched to a reference but kept its db.encrypted.pwd flag.
        System.setProperty("sict.db.pwd", TestDatabase.PASSWORD);

        assertLoadsWith("db.pwd", "${sysprop:sict.db.pwd}", "db.encrypted.pwd", "true");
    }

    @Test
    void oldEncodedPasswordsStillWork() throws Exception {
        assertLoadsWith("db.pwd", TestDatabase.encoded(TestDatabase.PASSWORD), "db.encrypted.pwd", "true");
    }

    // ---- dataflow config attributes ---------------------------------------------------

    @Test
    void configAttributesHaveTheirReferencesResolved() throws Exception {
        Path in = Files.writeString(dir.resolve("in.csv"), "a,1\n");
        Path out = dir.resolve("out.csv");
        System.setProperty("sict.out", dir.toString());
        String config = """
                <dataflow>
                  <connector class="com.codeondemand.javapeppers.aleppo.connector.RecordConnector">
                    <source class="com.codeondemand.javapeppers.aleppo.source.RecordSource">
                      <reader class="com.codeondemand.javapeppers.aleppo.reader.FileSourceReader" file="%s"/>
                      <parser class="com.codeondemand.javapeppers.aleppo.parser.DelimiterParser" delimiter=","/>
                    </source>
                    <destination>
                      <builder class="com.codeondemand.javapeppers.aleppo.builder.CsvBuilder"/>
                      <writer class="com.codeondemand.javapeppers.aleppo.writer.FileRecordWriter" file="${sysprop:sict.out}/out.csv"/>
                    </destination>
                  </connector>
                </dataflow>
                """.formatted(in);

        ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(config);
        assertNotNull(connectors);
        assertTrue(new ProcessLauncher().process(connectors));

        assertEquals(List.of("a,1"), Files.readAllLines(out));
    }

    @Test
    void aConfigWithAnUnresolvableReferenceDoesNotLoad() {
        String config = """
                <dataflow>
                  <connector class="com.codeondemand.javapeppers.aleppo.connector.RecordConnector">
                    <destination>
                      <writer class="com.codeondemand.javapeppers.aleppo.writer.FileRecordWriter" file="${env:SICT_SURELY_UNSET}"/>
                    </destination>
                  </connector>
                </dataflow>
                """;

        try (LogCapture log = LogCapture.of("ConfigurationLoader")) {
            assertNull(new ConfigurationLoader().initializeWithString(config));
            assertFalse(log.messages().isEmpty());
            assertTrue(String.join("\n", log.messages()).contains("${env:SICT_SURELY_UNSET}"));
        }
    }
}
