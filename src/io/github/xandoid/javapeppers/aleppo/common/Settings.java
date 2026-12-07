package io.github.xandoid.javapeppers.aleppo.common;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * The settings a component accepts: the attributes it reads from its element
 * in a dataflow config. ConfigurationLoader checks a config against them, so a
 * misspelled or missing setting stops the config from loading instead of being
 * ignored.
 * <p>
 * A component declares them by overriding {@link Configurable#settings()}:
 * <pre>
 * public Settings settings() {
 *     return Settings.of(
 *             required("url", "where to send records"),
 *             optional("method", "POST, PUT or PATCH", "POST"),
 *             prefix("header.", "an extra request header, such as header.X-Api-Key"));
 * }
 * </pre>
 * A subclass that adds settings extends its parent's list:
 * {@code return super.settings().and(optional("suffix", "..."));}
 * <p>
 * Components that don't declare their settings ({@link #UNDECLARED}, the
 * default) aren't checked. The class attribute is always allowed.
 */
public final class Settings {

    /**
     * One setting.
     *
     * @param name         the attribute name, or for a prefix the start shared
     *                     by a family of attributes ("header.")
     * @param required     true if a config must give it
     * @param prefix       true if any attribute starting with name matches
     * @param description  what it does, for messages and documentation
     * @param defaultValue the value used when it is left out, or null
     */
    public record Setting(String name, boolean required, boolean prefix, String description, String defaultValue) {

        /** @return true if this setting covers the attribute of that name */
        public boolean matches(String attribute) {
            return prefix ? attribute.startsWith(name) : attribute.equals(name);
        }
    }

    /** Not declared: the component isn't checked. */
    public static final Settings UNDECLARED = new Settings(null, List.of());

    /** Declared, with no settings: any attribute other than class is a mistake. */
    public static final Settings NONE = new Settings(List.of(), List.of());

    private final List<Setting> settings;
    private final List<List<String>> oneOf;

    private Settings(List<Setting> settings, List<List<String>> oneOf) {
        this.settings = settings == null ? null : List.copyOf(settings);
        this.oneOf = List.copyOf(oneOf);
    }

    public static Settings of(Setting... settings) {
        return new Settings(List.of(settings), List.of());
    }

    public static Setting required(String name, String description) {
        return new Setting(name, true, false, description, null);
    }

    public static Setting optional(String name, String description) {
        return new Setting(name, false, false, description, null);
    }

    public static Setting optional(String name, String description, String defaultValue) {
        return new Setting(name, false, false, description, defaultValue);
    }

    /** Any attribute starting with {@code prefix}, such as "header." for header.X-Api-Key. */
    public static Setting prefix(String prefix, String description) {
        return new Setting(prefix, false, true, description, null);
    }

    /** These settings, plus {@code more}: for a subclass extending its parent's list. */
    public Settings and(Setting... more) {
        List<Setting> all = new ArrayList<>(settings == null ? List.of() : settings);
        Collections.addAll(all, more);
        return new Settings(all, oneOf);
    }

    /** At least one of these settings must be given (for example "file" or "field"). */
    public Settings requireOneOf(String... names) {
        List<List<String>> all = new ArrayList<>(oneOf);
        all.add(List.of(names));
        return new Settings(settings == null ? List.of() : settings, all);
    }

    /** @return false for {@link #UNDECLARED} */
    public boolean isDeclared() {
        return settings != null;
    }

    /** @return the settings, in the order declared (empty if undeclared) */
    public List<Setting> list() {
        return settings == null ? List.of() : settings;
    }

    /** @return the groups of which at least one setting must be given */
    public List<List<String>> oneOfGroups() {
        return oneOf;
    }

    /** @return the setting covering this attribute, if any */
    public Optional<Setting> find(String attribute) {
        return list().stream().filter(s -> s.matches(attribute)).findFirst();
    }
}
