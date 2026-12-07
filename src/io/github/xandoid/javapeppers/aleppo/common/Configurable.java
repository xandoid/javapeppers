package io.github.xandoid.javapeppers.aleppo.common;

/**
 * A component set up from the attributes of its element in a dataflow config.
 * It can declare the settings it accepts, so ConfigurationLoader can reject a
 * misspelled or missing one with a clear error.
 */
public interface Configurable {

    /**
     * @return the settings this component reads from its element, or
     * {@link Settings#UNDECLARED} (the default) to skip the check
     */
    default Settings settings() {
        return Settings.UNDECLARED;
    }
}
