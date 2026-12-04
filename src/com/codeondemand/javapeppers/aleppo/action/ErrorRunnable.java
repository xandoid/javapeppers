/**
 *
 */
package com.codeondemand.javapeppers.aleppo.action;

import com.codeondemand.javapeppers.aleppo.common.AleppoConstants;
import com.codeondemand.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Properties;

/**
 * This class will fail with a null pointer exception to allow testing
 * of any frameworks that handle things like that.
 * <p>
 * It logs the properties it is passed to the debug stream of
 * the logger.
 *
 * @author gfa
 */
public class ErrorRunnable extends AleppoRunnable {

    @Override
    public void run() {
        boolean result_value = true;
        if (processData != null
                && processData.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY) instanceof Properties p) {
            for (String key : p.stringPropertyNames()) {
                logger.debug("{}:{}", key, MiscUtil.maskIfSensitive(key, p.getProperty(key)));
            }
        }

        // Create a null pointer exception for testing the control harness if there is one.
        String foo = null;
        @SuppressWarnings({"null", "unused"}) int bar = foo.length();

        setChanged();
        notifyObservers(result_value);
    }

    private static final Logger logger = LogManager.getLogger(ErrorRunnable.class);
}
