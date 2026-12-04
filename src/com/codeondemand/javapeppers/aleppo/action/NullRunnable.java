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
 * This class provides a place holder that can be used as a null
 * processing step in a dataflow.  It always sends a notification
 * of success -- notifyObserver(true) -- before it exits the
 * run method.
 * <p>
 * It logs the properties it is passed to the debug stream of
 * the logger.
 *
 * @author gfa
 */
public class NullRunnable extends AleppoRunnable {

    private static final Logger logger = LogManager.getLogger(NullRunnable.class);

    @Override
    public void run() {
        try {
            if (processData != null
                    && processData.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY) instanceof Properties p) {
                for (String key : p.stringPropertyNames()) {
                    logger.debug("{}:{}", key, MiscUtil.maskIfSensitive(key, p.getProperty(key)));
                }
            }
        } finally {
            setChanged();
            notifyObservers(true);
        }
    }
}
