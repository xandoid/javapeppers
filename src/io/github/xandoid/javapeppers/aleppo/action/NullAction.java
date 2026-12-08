package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

/**
 * A process step that passes each record on unchanged, after waiting the
 * number of milliseconds given by the delay setting (none by default). Useful
 * for testing and as a placeholder.
 */
public class NullAction extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        return input;
    }

    @Override
    public boolean doInitialization() {
        if (pmap.containsKey("delay")) {
            delay = Long.parseLong((String) pmap.get("delay"));
        }
        return true;
    }

    private long delay = 0L;

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("delay", "milliseconds to wait for each record", "0").count());
    }
}
