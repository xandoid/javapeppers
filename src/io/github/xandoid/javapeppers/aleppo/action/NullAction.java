package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * A process step that passes each record on unchanged, after waiting the
 * number of milliseconds given by the delay setting (none by default). Useful
 * for testing and as a placeholder.
 */
public class NullAction extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        if (delay > 0) {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                // Keep the request to stop for the flow to see. (This used to
                // print a stack trace and clear it.)
                logger.debug("Interrupted while waiting; passing the record on");
                Thread.currentThread().interrupt();
            }
        }
        return input;
    }

    @Override
    public boolean doInitialization() {
        Object value = pmap.get("delay");
        // A blank delay (which the settings check lets through) means none.
        if (value != null && !value.toString().isBlank()) {
            delay = Long.parseLong(value.toString().trim());
        }
        return true;
    }

    private long delay = 0L;

    private static final Logger logger = LogManager.getLogger(NullAction.class);

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("delay", "milliseconds to wait for each record", "0").count());
    }
}
