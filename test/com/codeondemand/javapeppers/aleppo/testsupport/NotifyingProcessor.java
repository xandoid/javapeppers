package com.codeondemand.javapeppers.aleppo.testsupport;

import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.aleppo.common.RecordProcessor;

/**
 * Passes every record through unchanged and notifies its observers with
 * "seen:" plus the record's first field, so a configured observer has
 * something predictable to record.
 */
public class NotifyingProcessor extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        setChanged();
        notifyObservers("seen:" + input.getField(0).getData());
        return input;
    }

    @Override
    public void done() {
    }

    @Override
    public boolean doInitialization() {
        return true;
    }
}
