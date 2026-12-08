package io.github.xandoid.javapeppers.aleppo.flowcontrol;

import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.action.AleppoProcess;
import io.github.xandoid.javapeppers.aleppo.action.AleppoRunnable;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * An AleppoProcess for flow-control steps: it expects its runnable (a
 * FlowProcessStep or FlowProcessCheck) to report its outcome as a FlowResult,
 * and ignores a plain success or failure.
 *
 * @author gfa
 */
public class FlowCtrlNode extends AleppoProcess {

    /** Only FlowResult outcomes count; a plain success/failure is ignored. */
    @Override
    public void runnableFinished(AleppoRunnable runnable, boolean success, FlowResult flowResult) {
        logger.debug(AleppoMessages.getString("FlowCtrlNode.0") + runnable.getClass().getCanonicalName());
        if (flowResult != null) {
            super.runnableFinished(runnable, success, flowResult);
        }
    }

    private static final Logger logger = LogManager.getLogger(FlowCtrlNode.class);

}
