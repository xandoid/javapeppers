package io.github.xandoid.javapeppers.aleppo.monitor;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

/**
 * The base of monitors: process steps that look at each record (doMonitor),
 * count it and pass it on unchanged.
 */
public abstract class MonitorProcess extends RecordProcessor {

    /**
     * Allows initialization with data in a RecordCapsule format for
     * simplicity.
     *
     * @param rc A RecordCapsule containing information on the fields
     *           to be monitored.
     * @return true if successfully initialized.
     */
    public abstract boolean initialize(RecordCapsule rc);

    /**
     * Takes what the monitor needs from a record. Implementations must be
     * thread-safe.
     *
     * @param input The incoming record.
     * @return true if the record was counted (almost always).
     */
    protected abstract boolean doMonitor(RecordCapsule input);

    /**
     * Passes the record to doMonitor, counts it, and returns it unchanged.
     *
     * @param input The incoming record.
     * @return the same record.
     */
    public RecordCapsule processRecord(RecordCapsule input) {
        if (doMonitor(input)) {
            incrementRecordCount();
        }
        return input;
    }

    /**
     * Returns the number of records that this process has
     * monitored since instantiation or reset.
     *
     * @return The count of monitored records.
     */
    public long getRecordCount() {
        return recordCount;
    }

    /**
     * Just increment the record count for this monitor
     * class and return the new count.
     *
     * @return The new record count;
     */
    private synchronized long incrementRecordCount() {
        return ++recordCount;
    }

    /**
     * Default behavior is to just set the record
     * count to zero.
     *
     * @return return true always for the base class.
     */
    public synchronized boolean reset() {
        recordCount = 0L;
        initialized = false;
        return true;
    }


    protected long recordCount = 0L;
    @SuppressWarnings("unused")
    private boolean initialized = false;
}
