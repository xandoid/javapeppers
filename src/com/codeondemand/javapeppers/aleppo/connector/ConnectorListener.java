package com.codeondemand.javapeppers.aleppo.connector;

/**
 * Told when a RecordConnector has finished moving records.
 */
@FunctionalInterface
public interface ConnectorListener {

    /**
     * @param connector  the connector that finished
     * @param delivered  how many records reached the destinations
     * @param minRowsMet false if fewer records were read than the connector's
     *                   minrows setting requires, which counts as a failure
     */
    void connectorFinished(RecordConnector connector, long delivered, boolean minRowsMet);
}
