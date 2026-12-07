package io.github.xandoid.javapeppers.habanero.util.secrets;

import io.github.xandoid.javapeppers.habanero.util.misc.LegacyNames;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Replaces secret references in settings with the secrets they name, so
 * passwords and tokens don't have to be written in properties files or
 * dataflow configs:
 * <pre>
 * db.pwd   = ${env:ORDERS_DB_PWD}                 an environment variable
 * mail.pwd = ${file:/run/secrets/smtp_password}   a file's contents (one trailing line break removed)
 * api.key  = ${sysprop:api.key}                   a Java system property (-Dapi.key=...)
 * </pre>
 * <ul>
 * <li>A reference can be all of a value or part of it
 * ({@code Bearer ${env:API_TOKEN}}).</li>
 * <li>{@code ${env:PORT:-8080}} gives a default for when there is no
 * value.</li>
 * <li>{@code $${...}} is a literal {@code ${...}}.</li>
 * <li>Text like {@code ${HOME}}, with no provider name, is left alone.</li>
 * </ul>
 * Properties files loaded with MiscUtil.loadXMLPropertiesFile and the
 * attributes of a dataflow config are resolved when they are loaded. A
 * reference that can't be resolved stops the load with an error that names
 * the reference (never a secret).
 * <p>
 * More providers can be added: see {@link SecretProvider}.
 * <p>
 * Older configs stored passwords base64-encoded and flagged them as
 * "encrypted" (db.encrypted.pwd and similar). Those still work, but base64
 * isn't encryption, so using one logs a warning. A value that came from a
 * reference is never base64-decoded.
 */
public final class SecretResolver {

    private SecretResolver() {
    }

    /** ${name:reference}, optionally escaped as $${name:reference}. */
    private static final Pattern REFERENCE = Pattern.compile("(\\$?)\\$\\{([A-Za-z][A-Za-z0-9_.-]*):([^}]*)}");

    private static final Map<String, SecretProvider> providers = new ConcurrentHashMap<>();

    private static final Set<String> warned = ConcurrentHashMap.newKeySet();

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("SecretResolver");

    static {
        register(provider("env", System::getenv));
        register(provider("sysprop", System::getProperty));
        register(provider("file", SecretResolver::readSecretFile));
        loadPlugins(Thread.currentThread().getContextClassLoader());
    }

    /** Registers the providers that jars on this class loader list in META-INF/services. */
    static void loadPlugins(ClassLoader loader) {
        for (SecretProvider p : ServiceLoader.load(SecretProvider.class, loader)) {
            register(p);
        }
        loadLegacyPlugins(loader == null ? ClassLoader.getSystemClassLoader() : loader);
    }

    /**
     * Also registers providers listed in a services file under the pre-2.0
     * interface name (com.codeondemand.javapeppers...SecretProvider), for a
     * plug-in recompiled against 2.0 that kept its old file name. A plug-in still
     * compiled against the old interface can't work, and is reported.
     */
    private static void loadLegacyPlugins(ClassLoader loader) {
        String file = "META-INF/services/" + LegacyNames.OLD_PREFIX + "habanero.util.secrets.SecretProvider";
        try {
            for (java.net.URL url : java.util.Collections.list(loader.getResources(file))) {
                try (java.io.BufferedReader in = new java.io.BufferedReader(
                        new java.io.InputStreamReader(url.openStream(), StandardCharsets.UTF_8))) {
                    for (String line; (line = in.readLine()) != null; ) {
                        String name = line.replaceFirst("#.*", "").trim();
                        if (!name.isEmpty()) {
                            registerLegacy(loader, name, url);
                        }
                    }
                }
            }
        } catch (IOException e) {
            logger.warn("Couldn't read " + file + ": " + e);
        }
    }

    private static void registerLegacy(ClassLoader loader, String name, java.net.URL from) {
        try {
            Object o = Class.forName(LegacyNames.current(name), true, loader).getDeclaredConstructor().newInstance();
            if (o instanceof SecretProvider p) {
                register(p);
                logger.warn(from + " uses the pre-2.0 file name; rename it to META-INF/services/"
                        + SecretProvider.class.getName());
            } else {
                logger.warn(name + " (listed in " + from + ") isn't a " + SecretProvider.class.getName()
                        + "; recompile it against javapeppers 2.0");
            }
        } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
            logger.warn(name + " (listed in " + from + ") couldn't be loaded; recompile it against javapeppers 2.0: " + e);
        }
    }

    /**
     * Adds a provider, or replaces the one with the same name.
     *
     * @throws IllegalArgumentException if its name isn't usable in a reference
     */
    public static void register(SecretProvider provider) {
        String name = provider.name();
        if (name == null || !name.matches("[A-Za-z][A-Za-z0-9_.-]*")) {
            throw new IllegalArgumentException("Not a usable secret provider name: " + name);
        }
        providers.put(name.toLowerCase(Locale.ROOT), provider);
    }

    /** @return true if the value has a reference to resolve */
    public static boolean containsReference(String value) {
        if (value == null) {
            return false;
        }
        Matcher m = REFERENCE.matcher(value);
        while (m.find()) {
            if (m.group(1).isEmpty()) {
                return true;
            }
        }
        return false;
    }

    /**
     * @return the value with each reference replaced by its secret (and each
     * $${ by ${), or null for null
     * @throws SecretException if a reference names an unknown provider, or has
     *                         no value and no default
     */
    public static String resolve(String value) {
        if (value == null || !value.contains("${")) {
            return value;
        }
        Matcher m = REFERENCE.matcher(value);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            String replacement;
            if (!m.group(1).isEmpty()) {
                replacement = m.group().substring(1); // $${...} -> ${...}
            } else {
                replacement = lookup(m.group(2), m.group(3), m.group());
            }
            m.appendReplacement(sb, Matcher.quoteReplacement(replacement));
        }
        m.appendTail(sb);
        return sb.toString();
    }

    private static String lookup(String providerName, String reference, String whole) {
        SecretProvider provider = providers.get(providerName.toLowerCase(Locale.ROOT));
        if (provider == null) {
            throw new SecretException("Unknown secret provider \"" + providerName + "\" in " + whole
                    + " (known: " + String.join(", ", new TreeMap<>(providers).keySet()) + ")");
        }
        String dflt = null;
        int sep = reference.indexOf(":-");
        if (sep >= 0) {
            dflt = reference.substring(sep + 2);
            reference = reference.substring(0, sep);
        }
        String secret = provider.resolve(reference);
        if (secret == null) {
            if (dflt == null) {
                throw new SecretException("No value for " + whole);
            }
            secret = dflt;
        }
        return secret;
    }

    /**
     * @return a copy of the properties with every reference resolved; it
     * remembers which values came from references
     * @throws SecretException if a reference can't be resolved
     */
    public static Properties resolveProperties(Properties in) {
        ResolvedProperties out = new ResolvedProperties();
        for (Map.Entry<Object, Object> e : in.entrySet()) {
            Object v = e.getValue();
            if (v instanceof String s && containsReference(s)) {
                out.putResolved(e.getKey().toString(), resolve(s));
            } else {
                out.put(e.getKey(), v instanceof String s ? resolve(s) : v);
            }
        }
        return out;
    }

    /**
     * @return a copy of the settings with every reference resolved; it
     * remembers which values came from references
     * @throws SecretException if a reference can't be resolved
     */
    public static TreeMap<String, Object> resolveAttributes(TreeMap<String, Object> in) {
        ResolvedAttributes out = new ResolvedAttributes();
        for (Map.Entry<String, Object> e : in.entrySet()) {
            Object v = e.getValue();
            if (v instanceof String s && containsReference(s)) {
                out.putResolved(e.getKey(), resolve(s));
            } else {
                out.put(e.getKey(), v instanceof String s ? resolve(s) : v);
            }
        }
        return out;
    }

    /**
     * @return true if the setting's value was resolved from a reference (so
     * it is the secret itself and mustn't be decoded)
     */
    public static boolean fromReference(Map<?, ?> settings, String key) {
        return settings instanceof ReferenceAware r && r.fromReference(key);
    }

    /**
     * Reads a password setting.
     *
     * @param settings      properties or dataflow attributes
     * @param key           the password's key, such as "db.pwd"
     * @param legacyEncoded true if the setting is flagged as base64-encoded the
     *                      old way; it is then decoded, unless it came from a
     *                      reference, and a warning is logged
     * @return the password, or null if there is none
     */
    public static String password(Map<?, ?> settings, String key, boolean legacyEncoded) {
        Object v = settings == null ? null : settings.get(key);
        if (v == null) {
            return null;
        }
        String s = v.toString();
        return legacyEncoded && !fromReference(settings, key) ? decodeLegacy(s, key) : s;
    }

    /**
     * Decodes a password stored base64-encoded the old way, warning (once per
     * name) that this isn't encryption.
     *
     * @param what what the password is, for the warning, such as "db.pwd"
     */
    public static String decodeLegacy(String encoded, String what) {
        if (encoded == null) {
            return null;
        }
        if (warned.add(what)) {
            logger.warn(what + " is base64-encoded, which isn't encryption: anyone who can read it can "
                    + "decode it. Use a reference such as ${env:NAME} or ${file:/path} instead.");
        }
        return MiscUtil.decodeB64String(encoded);
    }

    private static String readSecretFile(String path) {
        try {
            String s = Files.readString(Path.of(path), StandardCharsets.UTF_8);
            if (s.endsWith("\r\n")) {
                return s.substring(0, s.length() - 2);
            }
            return s.endsWith("\n") ? s.substring(0, s.length() - 1) : s;
        } catch (NoSuchFileException e) {
            return null;
        } catch (IOException | RuntimeException e) {
            throw new SecretException("Couldn't read the secret file " + path + ": " + e.getClass().getSimpleName(), e);
        }
    }

    private static SecretProvider provider(String name, java.util.function.Function<String, String> lookup) {
        return new SecretProvider() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public String resolve(String reference) {
                return lookup.apply(reference);
            }
        };
    }

    /** Settings that remember which of their values came from references. */
    private interface ReferenceAware {
        boolean fromReference(String key);
    }

    private static final class ResolvedProperties extends Properties implements ReferenceAware {
        private static final long serialVersionUID = 1L;
        private final HashSet<String> resolvedKeys = new HashSet<>();

        void putResolved(String key, String value) {
            super.put(key, value);
            resolvedKeys.add(key);
        }

        @Override
        public synchronized Object put(Object key, Object value) {
            resolvedKeys.remove(String.valueOf(key)); // replaced, so no longer from a reference
            return super.put(key, value);
        }

        @Override
        public boolean fromReference(String key) {
            return resolvedKeys.contains(key);
        }
    }

    private static final class ResolvedAttributes extends TreeMap<String, Object> implements ReferenceAware {
        private static final long serialVersionUID = 1L;
        private final HashSet<String> resolvedKeys = new HashSet<>();

        void putResolved(String key, String value) {
            super.put(key, value);
            resolvedKeys.add(key);
        }

        @Override
        public Object put(String key, Object value) {
            resolvedKeys.remove(key);
            return super.put(key, value);
        }

        @Override
        public boolean fromReference(String key) {
            return resolvedKeys.contains(key);
        }
    }
}
