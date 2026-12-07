package io.github.xandoid.javapeppers.habanero.util.secrets;

import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import io.github.xandoid.javapeppers.testsupport.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** ${provider:reference} secret references. */
class SecretResolverTest {

    @TempDir
    Path dir;

    @AfterEach
    void clearSystemProperties() {
        System.clearProperty("srt.pwd");
        System.clearProperty("srt.user");
    }

    // ---- built-in providers -----------------------------------------------------------

    @Test
    void environmentVariables() {
        Map.Entry<String, String> var = System.getenv().entrySet().stream()
                .filter(e -> !e.getValue().contains("$")).findFirst().orElseThrow();

        assertEquals(var.getValue(), SecretResolver.resolve("${env:" + var.getKey() + "}"));
    }

    @Test
    void systemProperties() {
        System.setProperty("srt.pwd", "s3cret");

        assertEquals("s3cret", SecretResolver.resolve("${sysprop:srt.pwd}"));
    }

    @Test
    void filesLoseOneTrailingLineBreak() throws Exception {
        Path lf = Files.writeString(dir.resolve("lf"), "s3cret\n");
        Path crlf = Files.writeString(dir.resolve("crlf"), "s3cret\r\n");
        Path inner = Files.writeString(dir.resolve("inner"), "line1\nline2\n\n");

        assertEquals("s3cret", SecretResolver.resolve("${file:" + lf + "}"));
        assertEquals("s3cret", SecretResolver.resolve("${file:" + crlf + "}"));
        assertEquals("line1\nline2\n", SecretResolver.resolve("${file:" + inner + "}"));
    }

    // ---- syntax -----------------------------------------------------------------------

    @Test
    void referencesCanBePartOfAValueAndThereCanBeSeveral() {
        System.setProperty("srt.user", "svc");
        System.setProperty("srt.pwd", "s3cret");

        assertEquals("jdbc:x://svc:s3cret@db", SecretResolver.resolve("jdbc:x://${sysprop:srt.user}:${sysprop:srt.pwd}@db"));
    }

    @Test
    void defaultsAreUsedWhenThereIsNoValue() {
        assertEquals("8080", SecretResolver.resolve("${sysprop:srt.missing:-8080}"));
        assertEquals("", SecretResolver.resolve("${env:SRT_SURELY_UNSET_VAR:-}"));
        assertEquals("fallback", SecretResolver.resolve("${file:" + dir.resolve("missing") + ":-fallback}"));
        System.setProperty("srt.pwd", "set");
        assertEquals("set", SecretResolver.resolve("${sysprop:srt.pwd:-unused}"));
    }

    @Test
    void textThatIsNotAReferenceIsLeftAlone() {
        assertEquals("${HOME}/x and $5 and {a:b}", SecretResolver.resolve("${HOME}/x and $5 and {a:b}"));
        assertEquals("plain", SecretResolver.resolve("plain"));
        assertNull(SecretResolver.resolve(null));
        assertFalse(SecretResolver.containsReference("${HOME}"));
    }

    @Test
    void aDoubledDollarIsALiteralReference() {
        assertEquals("keep ${env:X} as is", SecretResolver.resolve("keep $${env:X} as is"));
        assertFalse(SecretResolver.containsReference("$${env:X}"));
    }

    @Test
    void secretsThatLookLikeReplacementSyntaxAreInsertedAsIs() {
        System.setProperty("srt.pwd", "a$1\\b");

        assertEquals("pw=a$1\\b", SecretResolver.resolve("pw=${sysprop:srt.pwd}"));
    }

    // ---- failures ---------------------------------------------------------------------

    @Test
    void aMissingValueFailsNamingTheReference() {
        SecretException e = assertThrows(SecretException.class,
                () -> SecretResolver.resolve("${env:SRT_SURELY_UNSET_VAR}"));

        assertEquals("No value for ${env:SRT_SURELY_UNSET_VAR}", e.getMessage());
    }

    @Test
    void anUnknownProviderFailsListingTheKnownOnes() {
        SecretException e = assertThrows(SecretException.class, () -> SecretResolver.resolve("${evn:X}"));

        String m = e.getMessage();
        // Other tests may have registered more providers, so check the built-in ones individually.
        assertTrue(m.contains("\"evn\"") && m.contains("known: ") && m.contains("env") && m.contains("file")
                && m.contains("sysprop"), m);
    }

    @Test
    void anUnreadableFileFailsWithoutItsContents() throws Exception {
        Path directory = Files.createDirectory(dir.resolve("not-a-file"));

        SecretException e = assertThrows(SecretException.class, () -> SecretResolver.resolve("${file:" + directory + "}"));
        assertTrue(e.getMessage().contains(directory.toString()), e.getMessage());
    }

    // ---- other providers --------------------------------------------------------------

    @Test
    void providersCanBeRegistered() {
        SecretResolver.register(new SecretProvider() {
            public String name() {
                return "upper";
            }

            public String resolve(String reference) {
                return reference.toUpperCase();
            }
        });

        assertEquals("ABC", SecretResolver.resolve("${upper:abc}"));
        assertEquals("ABC", SecretResolver.resolve("${UPPER:abc}"), "names ignore case");
    }

    /** Found through META-INF/services. */
    public static class ReversingProvider implements SecretProvider {
        public String name() {
            return "reversed";
        }

        public String resolve(String reference) {
            return new StringBuilder(reference).reverse().toString();
        }
    }

    @Test
    void providersInJarsAreFoundAutomatically() throws Exception {
        Path services = Files.createDirectories(dir.resolve("META-INF/services"));
        Files.writeString(services.resolve(SecretProvider.class.getName()),
                "# a comment\n" + ReversingProvider.class.getName() + "\n");

        try (URLClassLoader loader = new URLClassLoader(new URL[]{dir.toUri().toURL()}, getClass().getClassLoader())) {
            SecretResolver.loadPlugins(loader);
        }

        assertEquals("cba", SecretResolver.resolve("${reversed:abc}"));
    }

    /** Found through a services file with the pre-2.0 name. */
    public static class LegacyListedProvider implements SecretProvider {
        public String name() {
            return "legacylisted";
        }

        public String resolve(String reference) {
            return "found " + reference;
        }
    }

    @Test
    void providersListedUnderThePre20FileNameAreFoundToo() throws Exception {
        Path services = Files.createDirectories(dir.resolve("META-INF/services"));
        Files.writeString(services.resolve("com.codeondemand.javapeppers.habanero.util.secrets.SecretProvider"),
                LegacyListedProvider.class.getName() + "\n");

        try (URLClassLoader loader = new URLClassLoader(new URL[]{dir.toUri().toURL()}, getClass().getClassLoader());
             LogCapture log = LogCapture.of("SecretResolver")) {
            SecretResolver.loadPlugins(loader);
            assertTrue(String.join("\n", log.messages()).contains("uses the pre-2.0 file name"), log.messages().toString());
        }

        assertEquals("found x", SecretResolver.resolve("${legacylisted:x}"));
    }

    @Test
    void unusableProviderNamesAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> SecretResolver.register(new SecretProvider() {
            public String name() {
                return "has space";
            }

            public String resolve(String reference) {
                return null;
            }
        }));
    }

    // ---- settings maps and old base64 passwords ---------------------------------------

    @Test
    void resolvedPropertiesRememberWhichValuesCameFromReferences() {
        System.setProperty("srt.pwd", "s3cret");
        Properties in = new Properties();
        in.setProperty("db.pwd", "${sysprop:srt.pwd}");
        in.setProperty("db.uid", "svc");

        Properties out = SecretResolver.resolveProperties(in);

        assertEquals("s3cret", out.getProperty("db.pwd"));
        assertEquals("${sysprop:srt.pwd}", in.getProperty("db.pwd"), "the original is unchanged");
        assertTrue(SecretResolver.fromReference(out, "db.pwd"));
        assertFalse(SecretResolver.fromReference(out, "db.uid"));
        out.setProperty("db.pwd", "replaced");
        assertFalse(SecretResolver.fromReference(out, "db.pwd"), "a replaced value isn't from a reference");
    }

    @Test
    void resolvedAttributesRememberToo() {
        System.setProperty("srt.pwd", "s3cret");
        TreeMap<String, Object> in = new TreeMap<>(Map.of("mqtt.pwd", "${sysprop:srt.pwd}", "topic", "t"));

        TreeMap<String, Object> out = SecretResolver.resolveAttributes(in);

        assertEquals("s3cret", out.get("mqtt.pwd"));
        assertTrue(SecretResolver.fromReference(out, "mqtt.pwd"));
        assertFalse(SecretResolver.fromReference(out, "topic"));
        assertFalse(SecretResolver.fromReference(in, "mqtt.pwd"), "plain maps know nothing");
    }

    @Test
    void oldEncodedPasswordsAreDecodedWithAWarning() {
        Properties p = new Properties();
        p.setProperty("legacy.pwd", MiscUtil.encodeB64String("s3cret"));

        try (LogCapture log = LogCapture.of("SecretResolver")) {
            assertEquals("s3cret", SecretResolver.password(p, "legacy.pwd", true));
            assertEquals("s3cret", SecretResolver.password(p, "legacy.pwd", true));
            assertEquals(1, log.messages().size(), "warns once: " + log.messages());
            assertTrue(log.messages().get(0).contains("legacy.pwd is base64-encoded, which isn't encryption"));
            assertFalse(log.messages().get(0).contains("s3cret"));
        }
    }

    @Test
    void passwordsFromReferencesAreNeverDecoded() {
        System.setProperty("srt.pwd", "s3cret");
        Properties in = new Properties();
        in.setProperty("mail.pwd", "${sysprop:srt.pwd}");

        Properties resolved = SecretResolver.resolveProperties(in);

        assertEquals("s3cret", SecretResolver.password(resolved, "mail.pwd", true));
    }

    @Test
    void plainPasswordsAreReturnedAsIs() {
        Properties p = new Properties();
        p.setProperty("db.pwd", "plain");

        assertEquals("plain", SecretResolver.password(p, "db.pwd", false));
        assertNull(SecretResolver.password(p, "missing", true));
        assertNull(SecretResolver.password(null, "db.pwd", false));
    }
}
