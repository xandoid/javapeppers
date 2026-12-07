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
 *             optional("method", "how to send them", "POST").oneOf("POST", "PUT", "PATCH"),
 *             optional("retries", "how many times to retry", "0").count(),
 *             prefix("header.", "an extra request header, such as header.X-Api-Key"));
 * }
 * </pre>
 * The type methods ({@link Setting#flag()}, {@link Setting#count()},
 * {@link Setting#oneOf(String...)} and so on) say what kind of value a setting
 * takes, so a config with "ture" or "ten" is rejected when it loads.
 * <p>
 * A subclass that adds settings extends its parent's list:
 * {@code return super.settings().and(optional("suffix", "..."));}
 * <p>
 * Components that don't declare their settings ({@link #UNDECLARED}, the
 * default) aren't checked. The class attribute is always allowed.
 */
public final class Settings {

    /**
     * What kind of value a setting takes. ConfigurationLoader rejects a value
     * that isn't one (FLAG, COUNT, NUMBER and CHOICE); the others are for
     * tools such as {@code ComponentCatalog} and config editors.
     */
    public enum Type {
        /** Any text (the default). */
        TEXT("text"),
        /** true or false, in any case. */
        FLAG("flag"),
        /** A whole number, 0 or more. */
        COUNT("count"),
        /** A number, which may have decimals or be negative. */
        NUMBER("number"),
        /** One of a fixed list of values, in any case. */
        CHOICE("choice"),
        /** The name of a file. */
        FILE("file"),
        /** The name of a folder. */
        FOLDER("folder"),
        /** A password or other secret: best given as a ${env:...} or ${file:...} reference. */
        SECRET("secret");

        private final String word;

        Type(String word) {
            this.word = word;
        }

        /** @return the type's name in lower case, as the catalog writes it */
        public String word() {
            return word;
        }
    }

    /**
     * One setting.
     *
     * @param name         the attribute name, or for a prefix the start shared
     *                     by a family of attributes ("header.")
     * @param required     true if a config must give it
     * @param prefix       true if any attribute starting with name matches
     * @param description  what it does, for messages and documentation
     * @param defaultValue the value used when it is left out, or null
     * @param type         what kind of value it takes
     * @param choices      the values allowed, for a {@link Type#CHOICE}; otherwise empty
     */
    public record Setting(String name, boolean required, boolean prefix, String description, String defaultValue,
                          Type type, List<String> choices) {

        public Setting {
            type = type == null ? Type.TEXT : type;
            choices = choices == null ? List.of() : List.copyOf(choices);
            if (type == Type.CHOICE && choices.isEmpty()) {
                throw new IllegalArgumentException(name + ": a choice needs its values");
            }
            if (type != Type.CHOICE && !choices.isEmpty()) {
                throw new IllegalArgumentException(name + ": only a choice has values");
            }
        }

        /** A text setting, as in 1.1. */
        public Setting(String name, boolean required, boolean prefix, String description, String defaultValue) {
            this(name, required, prefix, description, defaultValue, Type.TEXT, List.of());
        }

        /** @return true if this setting covers the attribute of that name */
        public boolean matches(String attribute) {
            return prefix ? attribute.startsWith(name) : attribute.equals(name);
        }

        /** @return this setting, taking true or false */
        public Setting flag() {
            return withType(Type.FLAG);
        }

        /** @return this setting, taking a whole number, 0 or more */
        public Setting count() {
            return withType(Type.COUNT);
        }

        /** @return this setting, taking a number */
        public Setting number() {
            return withType(Type.NUMBER);
        }

        /** @return this setting, taking the name of a file */
        public Setting file() {
            return withType(Type.FILE);
        }

        /** @return this setting, taking the name of a folder */
        public Setting folder() {
            return withType(Type.FOLDER);
        }

        /** @return this setting, taking a password or other secret */
        public Setting secret() {
            return withType(Type.SECRET);
        }

        /** @return this setting, taking one of {@code values} (matched in any case) */
        public Setting oneOf(String... values) {
            return new Setting(name, required, prefix, description, defaultValue, Type.CHOICE, List.of(values));
        }

        private Setting withType(Type t) {
            return new Setting(name, required, prefix, description, defaultValue, t, List.of());
        }

        /**
         * Checks a value against this setting's type. A blank value isn't
         * checked: whether one is allowed is up to the component.
         *
         * @return what is wrong with it ("must be true or false"), or null if
         * nothing is
         */
        public String problem(String value) {
            if (value == null || value.isBlank()) {
                return null;
            }
            String v = value.trim();
            return switch (type) {
                case FLAG -> v.equalsIgnoreCase("true") || v.equalsIgnoreCase("false") ? null : "must be true or false";
                case COUNT -> isCount(v) ? null : "must be a whole number, 0 or more";
                case NUMBER -> isNumber(v) ? null : "must be a number";
                case CHOICE -> choices.stream().anyMatch(v::equalsIgnoreCase) ? null
                        : "must be " + (choices.size() == 1 ? choices.get(0)
                        : String.join(", ", choices.subList(0, choices.size() - 1)) + " or " + choices.get(choices.size() - 1));
                default -> null;
            };
        }

        private static boolean isCount(String v) {
            if (!v.chars().allMatch(c -> c >= '0' && c <= '9')) {
                return false;
            }
            try {
                Long.parseLong(v);
                return true;
            } catch (NumberFormatException e) {
                return false; // too big
            }
        }

        private static boolean isNumber(String v) {
            try {
                return Double.isFinite(Double.parseDouble(v)) && !v.endsWith("d") && !v.endsWith("D")
                        && !v.endsWith("f") && !v.endsWith("F");
            } catch (NumberFormatException e) {
                return false;
            }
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
