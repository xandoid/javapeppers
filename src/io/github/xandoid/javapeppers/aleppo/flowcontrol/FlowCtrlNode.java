/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.flowcontrol;

import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.action.AleppoProcess;
import io.github.xandoid.javapeppers.aleppo.action.AleppoRunnable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * This class extends AleppoProcess and expects that the AleppoRunnable
 * class that it is monitoring is sending an update via a FlowResult
 * object.
 *
 * @author gfa
 */
public class FlowCtrlNode extends AleppoProcess {

    /** Only FlowResult outcomes count; a plain success/failure is ignored. */
    @Override
    public void runnableFinished(AleppoRunnable runnable, boolean success, FlowResult flowResult) {
        logger.debug(AleppoMessages.getString("FlowCtrlNode.0") + runnable.getClass().getCanonicalName()); //$NON-NLS-1$
        if (flowResult != null) {
            super.runnableFinished(runnable, success, flowResult);
        }
    }

    private static final Logger logger = LogManager.getLogger(FlowCtrlNode.class);

}
