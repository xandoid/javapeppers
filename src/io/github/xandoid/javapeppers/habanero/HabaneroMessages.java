package io.github.xandoid.javapeppers.habanero;

import java.util.MissingResourceException;
import java.util.ResourceBundle;

/**
 * Looks up the habanero utilities' log and error messages in messages.properties.
 */
public class HabaneroMessages {
    private static final String BUNDLE_NAME = "io.github.xandoid.javapeppers.habanero.messages";

    private static final ResourceBundle RESOURCE_BUNDLE = ResourceBundle.getBundle(BUNDLE_NAME);

    private HabaneroMessages() {
    }

    public static String getString(String key) {
        try {
            return RESOURCE_BUNDLE.getString(key);
        } catch (MissingResourceException e) {
            return '!' + key + '!';
        }
    }
}
