package io.github.xandoid.javapeppers.habanero.util.process;

/**
 * Told when a habanero Process has finished.
 */
@FunctionalInterface
public interface ProcessListener {

    /**
     * @param process the process that finished
     * @param result  process-specific result; RecordLoader reports the
     *                number of records processed as a Long
     */
    void processFinished(Process process, Object result);
}
