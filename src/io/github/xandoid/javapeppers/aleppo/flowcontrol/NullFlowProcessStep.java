package io.github.xandoid.javapeppers.aleppo.flowcontrol;


import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * A placeholder step for process flows. It always succeeds, unless its
 * step_result setting is false.
 *
 * @author gfa
 */
public class NullFlowProcessStep extends FlowProcessStep {

    @Override
    protected void doRun() {
        if (pmap.containsKey("stepname")) {
            logger.debug(AleppoMessages.getString("NullFlowProcessStep.1") + pmap.get("stepname"));
        } else {
            logger.debug(AleppoMessages.getString("NullFlowProcessStep.3"));
        }
    }

    /**
     * @return the step_result setting as a flag, or true if it isn't given.
     */
    protected boolean isSuccessfulRun() {
        boolean retval = true;
        if (pmap.containsKey("step_result")) {
            retval = Boolean.parseBoolean((String) pmap.get("step_result"));
        }
        return retval;
    }

    private static final Logger logger = LogManager.getLogger(NullFlowProcessStep.class);

}
