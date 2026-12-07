package io.github.xandoid.javapeppers.habanero.util.misc;

import org.apache.logging.log4j.LogManager;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Maps class names from before javapeppers 2.0, when the packages were under
 * com.codeondemand.javapeppers, to their current io.github.xandoid.javapeppers
 * names, so dataflow and MQTT task configs written for 1.x keep loading.
 * Each old name is logged once as a warning, so configs can be updated.
 */
public final class LegacyNames {

    /** The package root before 2.0. */
    public static final String OLD_PREFIX = "com.codeondemand.javapeppers.";

    /** The package root from 2.0. */
    public static final String NEW_PREFIX = "io.github.xandoid.javapeppers.";

    private static final Set<String> warned = ConcurrentHashMap.newKeySet();

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("LegacyNames");

    private LegacyNames() {
    }

    /**
     * @return the current name for a class named the pre-2.0 way, or the name
     * unchanged (null stays null)
     */
    public static String current(String className) {
        if (className == null) {
            return null;
        }
        String name = className.trim();
        if (!name.startsWith(OLD_PREFIX)) {
            return className;
        }
        String renamed = NEW_PREFIX + name.substring(OLD_PREFIX.length());
        if (warned.add(name)) {
            logger.warn(name + " is the pre-2.0 name of " + renamed
                    + "; it still works, but please update your config");
        }
        return renamed;
    }
}
