package io.github.xandoid.javapeppers.aleppo.common;

import org.junit.jupiter.api.Test;

import java.util.List;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.optional;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.prefix;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.required;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
}
