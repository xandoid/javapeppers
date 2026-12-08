package io.github.xandoid.javapeppers.aleppo;

import java.util.MissingResourceException;
import java.util.ResourceBundle;

/**
 * Looks up the Aleppo framework's log and error messages in aleppo_messages.properties.
 */
public class AleppoMessages {
    private static final String BUNDLE_NAME = "io.github.xandoid.javapeppers.aleppo.aleppo_messages";

    private static final ResourceBundle RESOURCE_BUNDLE = ResourceBundle.getBundle(BUNDLE_NAME);

    private AleppoMessages() {
    }

    public static String getString(String key) {
        try {
            return RESOURCE_BUNDLE.getString(key);
        } catch (MissingResourceException e) {
            return '!' + key + '!';
        }
    }
}
