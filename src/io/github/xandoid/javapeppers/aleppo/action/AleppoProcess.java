package io.github.xandoid.javapeppers.aleppo.action;

import io.github.xandoid.javapeppers.habanero.util.misc.LegacyNames;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import io.github.xandoid.javapeppers.aleppo.flowcontrol.FlowResult;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * An AleppoProcess is a process step that runs an AleppoRunnable on a separate
 * thread, so a processing class can be written by extending AleppoRunnable. The
 * runnable is named by the step's runnable setting, and the step's other
 * settings are passed on to it.
 * <p>
 * Typically, AleppoProcess and AleppoRunnable are used to pass a single token
 * through a process flow and do some complex processing at each step (see the
 * flowcontrol package), although they are also a convenient way to wrap
 * existing classes for use in a dataflow.
 *
 * @author gfa
 */
public class AleppoProcess extends RecordProcessor implements RunnableListener {

    public RecordCapsule processRecord(RecordCapsule input) {
        RecordCapsule retval = null;

        if (!this.initialized) {
            this.initialized = doInitialization();
            if (!this.initialized) {
                logger.error(AleppoMessages.getString("AleppoProcess.0"));
            }
        }

        if (process != null) {

            logger.debug(AleppoMessages.getString("AleppoProcess.1") + process.toString());

            process.setParameters(pmap);
            process.setProcessData(input);

            // Clear the previous record's outcome. A runnable that throws
            // never notifies, and must not inherit an earlier success.
            process_result = false;

            Thread procThread = new Thread(process);

            procThread.start();
            try {
                procThread.join();
            } catch (InterruptedException e) {
                logger.error(e.toString());
            }
        } else {
            logger.error(AleppoMessages.getString("AleppoProcess.2"));
        }

        // Only return a non-null value if the underlying Runnable successfully
        // completed with a 'true' for process_result.
        if (process_result) {

            retval = input;
            input.addDataCapsule(new DataCapsule("Process Result for " + runnable_name + " : ", process_result), false);
            if (process != null) {
                logger.debug(AleppoMessages.getString("AleppoProcess.3") + process.getClass().toString() + AleppoMessages.getString("AleppoProcess.4"));
            }
        } else {
            if (process != null) {
                logger.debug(AleppoMessages.getString("AleppoProcess.5") +
                        process.getClass().toString() + AleppoMessages.getString("AleppoProcess.6"));

            }
        }
        return retval;
    }

    /**
     * Creates the AleppoRunnable named by the step's runnable setting. It doesn't
     * start the runnable: it only creates it and adds itself as a listener for its
     * outcome.
     */
    public boolean doInitialization() {
        boolean retval = false;
        if (pmap.containsKey(AleppoConstants.ALEPPO_CLASS_RUNNABLE_KEY)) {
            // Pre-2.0 names (com.codeondemand.javapeppers...) still work, with a warning.
            runnable_name = LegacyNames.current((String) pmap.get(AleppoConstants.ALEPPO_CLASS_RUNNABLE_KEY));
            try {
                // Attempt to create the specified object.
                Object temp = Class.forName(runnable_name).getDeclaredConstructor().newInstance();
                if (temp instanceof AleppoRunnable) {
                    process = (AleppoRunnable) temp;
                    process.addRunnableListener(this);
                    logger.debug(AleppoMessages.getString("AleppoProcess.7")
                            + process.getClass().toString());
                    retval = true;
                } else {

                    // If not a runnable, then dump the object that was created.
                    temp = null;
                    logger.error(AleppoMessages.getString("AleppoProcess.8"));
                }
            } catch (ReflectiveOperationException e) {
                logger.error(e);
            }
        }
        return retval;
    }

    /**
     * Records the outcome of the AleppoRunnable executed by this AleppoProcess.
     *
     * @param runnable   The runnable that finished
     * @param success    Whether it succeeded
     * @param flowResult The detailed result for flow-control steps, or null
     */
    public void runnableFinished(AleppoRunnable runnable, boolean success, FlowResult flowResult) {
        process_result = success;
        Object detail = flowResult != null ? flowResult : success;
        logger.debug(AleppoMessages.getString("AleppoProcess.11")
                + runnable.getClass() + AleppoMessages.getString("AleppoProcess.12") + detail);
    }

    private boolean initialized = false;
    private AleppoRunnable process = null;
    private boolean process_result = false;
    private String runnable_name = null;

    // Class specific log4j logger
    private static final Logger logger = LogManager.getLogger(AleppoProcess.class);

    /** Not checked: the accepted settings depend on the runnable. */
    @Override
    public Settings settings() {
        // Not declared on purpose: AleppoProcess passes all its attributes on to the
        // runnable it names, so what it accepts depends on that runnable.
        return Settings.UNDECLARED;
    }
}
