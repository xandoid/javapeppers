package io.github.xandoid.javapeppers.habanero.util.misc;

import org.apache.logging.log4j.LogManager;

import java.util.Properties;

/**
 * A base class for applications configured by an XML properties file, named by
 * the app.property.file system property.
 */
public class BaseApplication {

    public void initialize() {

        // Load the property file and pull in the properties
        String pfile = System.getProperty("app.property.file");

        if (pfile == null) {
            // Load the property file and pull in the properties
            pfile = getClass().getSimpleName() + ".properties";
        }

        // Attempt to load the properties file.  This may fail, but if so
        // just log an error since we may not have have a valid name
        // for a property file.
        if (!pfile.equals("")) {
            properties = MiscUtil.loadXMLPropertiesFile(pfile);
        } else {
            logger.error("No properties file found or loaded: " + pfile);
        }
    }

    /**
     * Returns the connection.count property from the application's properties
     * file.
     *
     * @return the property's value, or "1" if it isn't set.
     */
    protected String getProperty() {
        String ret = "1";
        if (properties != null) {
            ret = properties.getProperty("connection.count", "1");
        }
        return ret;
    }

    /**
     * Provides a convenience method for accessing a property
     * that has been loaded from the main properties file for
     * the application.
     *
     * @param key The name of the property.
     * @return The value of the property if it exists, otherwise null.
     */
    protected String getProperty(String key) {
        String ret = null;
        if (properties != null) {
            ret = properties.getProperty(key);
        }
        return ret;
    }

    /**
     * Does nothing: BaseApplication is a base class for applications.
     *
     * @param args ignored
     */
    public static void main(String[] args) {
    }

    protected Properties properties = null;
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("BaseApplication");

}
