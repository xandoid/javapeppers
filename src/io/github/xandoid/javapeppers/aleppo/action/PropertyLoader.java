package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Properties;

/**
 * The PropertyLoader class expects to load a file that is in the standard format
 * for an XML Java property file.
 *
 * @author gfa
 */
public class PropertyLoader extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        if (props != null && input != null) {
            // If there is already a global set of properties, then add/update the properties with
            // the values read from this process node.
            if (input.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY) instanceof Properties temp) {
                for (String key : props.stringPropertyNames()) {
                    temp.setProperty(key, props.getProperty(key));
                }
            } else {
                input.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY, props.clone());
                logger.debug("Adding global properties to RecordCapsule");
            }
        }
        return input;
    }

    @Override
    public boolean doInitialization() {
        boolean retval = false;
        if (props == null && pmap.containsKey(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FILE)) {
            props = MiscUtil.loadXMLPropertiesFile((String) pmap.get(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FILE));

            // This just logs the properties that are being loaded.
            if (props != null) {
                for (String key : props.stringPropertyNames()) {
                    logger.debug("property {} = {}", key, MiscUtil.maskIfSensitive(key, props.getProperty(key)));
                }
                retval = true;
            } else {
                logger.error("Unable to load the property file: " + pmap.get(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FILE).toString());
            }
        }

        return retval;
    }

    private Properties props = null;
    private static final Logger logger = LogManager.getLogger(PropertyLoader.class);

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("file", "a properties file on the classpath, if the connector has none").file());
    }
}
