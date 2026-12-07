package io.github.xandoid.javapeppers.aleppo.common;

import org.junit.jupiter.api.Test;

import java.util.List;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.optional;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.prefix;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.required;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The Settings a component declares. */
class SettingsTest {

    private final Settings settings = Settings.of(
            required("url", "where"),
            optional("method", "how", "POST"),
            prefix("header.", "headers"));

    @Test
    void findsSettingsByNameAndPrefix() {
        assertEquals("url", settings.find("url").orElseThrow().name());
        assertEquals("header.", settings.find("header.X-Api-Key").orElseThrow().name());
        assertTrue(settings.find("ulr").isEmpty());
        assertTrue(settings.find("header").isEmpty(), "a prefix needs its dot");
    }

    @Test
    void aSubclassCanExtendItsParentsSettings() {
        Settings more = settings.and(optional("suffix", "end")).requireOneOf("url", "suffix");

        assertEquals(List.of("url", "method", "header.", "suffix"), more.list().stream().map(Settings.Setting::name).toList());
        assertEquals(List.of(List.of("url", "suffix")), more.oneOfGroups());
        assertEquals(3, settings.list().size(), "the original is unchanged");
    }

    @Test
    void undeclaredAndNoneDiffer() {
        assertFalse(Settings.UNDECLARED.isDeclared());
        assertTrue(Settings.NONE.isDeclared());
        assertTrue(Settings.NONE.list().isEmpty());
    }

    @Test
    void componentsAreUndeclaredByDefault() {
        assertFalse(new Configurable() {
        }.settings().isDeclared());
    }

    // ---- types ------------------------------------------------------------------------

    @Test
    void settingsAreTextUnlessTyped() {
        Settings.Setting s = optional("name", "what");

        assertEquals(Settings.Type.TEXT, s.type());
        assertEquals(List.of(), s.choices());
        assertNull(s.problem("anything at all"));
        assertEquals(Settings.Type.TEXT, new Settings.Setting("n", false, false, "d", null).type(), "1.1's constructor");
    }

    @Test
    void typingASettingKeepsEverythingElse() {
        Settings.Setting s = required("retries", "how many").count();

        assertEquals("retries", s.name());
        assertTrue(s.required());
        assertEquals(Settings.Type.COUNT, s.type());
        assertEquals("POST", optional("method", "how", "POST").oneOf("POST", "PUT").defaultValue());
    }

    @Test
    void aFlagIsTrueOrFalseInAnyCase() {
        Settings.Setting s = optional("append", "add").flag();

        assertNull(s.problem("true"));
        assertNull(s.problem(" FALSE "));
        assertEquals("must be true or false", s.problem("yes"));
        assertEquals("must be true or false", s.problem("1"));
    }

    @Test
    void aCountIsAWholeNumberOfZeroOrMore() {
        Settings.Setting s = optional("retries", "how many").count();

        assertNull(s.problem("0"));
        assertNull(s.problem("1000"));
        assertEquals("must be a whole number, 0 or more", s.problem("-1"));
        assertEquals("must be a whole number, 0 or more", s.problem("1.5"));
        assertEquals("must be a whole number, 0 or more", s.problem("ten"));
        assertEquals("must be a whole number, 0 or more", s.problem("99999999999999999999"), "too big for a long");
    }

    @Test
    void aNumberMayHaveDecimalsOrASign() {
        Settings.Setting s = optional("lat", "where").number();

        assertNull(s.problem("-33.86"));
        assertNull(s.problem("151"));
        assertNull(s.problem("1e3"));
        assertEquals("must be a number", s.problem("north"));
        assertEquals("must be a number", s.problem("NaN"));
        assertEquals("must be a number", s.problem("2d"), "Java's suffixes aren't numbers in a config");
    }

    @Test
    void aChoiceIsOneOfItsValuesInAnyCase() {
        Settings.Setting s = optional("method", "how").oneOf("POST", "PUT", "PATCH");

        assertEquals(Settings.Type.CHOICE, s.type());
        assertNull(s.problem("put"));
        assertEquals("must be POST, PUT or PATCH", s.problem("GET"));
        assertEquals("must be lf or crlf", optional("e", "end").oneOf("lf", "crlf").problem("cr"));
        assertEquals("must be yes", optional("y", "only").oneOf("yes").problem("no"));
    }

    @Test
    void blankValuesAreLeftToTheComponent() {
        assertNull(optional("n", "count").count().problem(""));
        assertNull(optional("n", "count").count().problem(null));
    }

    @Test
    void fileFolderAndSecretAreNotChecked() {
        assertNull(optional("f", "a file").file().problem("no such file"));
        assertNull(optional("d", "a folder").folder().problem("/nowhere"));
        assertNull(optional("p", "a password").secret().problem("hunter2"));
    }

    @Test
    void aChoiceNeedsValuesAndOnlyAChoiceHasThem() {
        assertThrows(IllegalArgumentException.class, () -> optional("m", "how").oneOf());
        assertThrows(IllegalArgumentException.class,
                () -> new Settings.Setting("m", false, false, "how", null, Settings.Type.FLAG, List.of("a")));
    }
}
