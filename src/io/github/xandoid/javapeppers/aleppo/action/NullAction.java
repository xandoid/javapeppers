package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

public class NullAction extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            // TODO Auto-generated catch block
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
