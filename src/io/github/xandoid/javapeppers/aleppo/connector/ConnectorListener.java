package io.github.xandoid.javapeppers.aleppo.connector;

/**
 * Told when a RecordConnector has finished moving records.
 */
@FunctionalInterface
public interface ConnectorListener {

    /**
     * @param connector  the connector that finished
     * @param delivered  how many records reached the destinations
     * @param succeeded  false if the run failed: fewer records were read than the
     *                   connector's minrows setting requires, or a record couldn't
     *                   be read, processed or written (see
     *                   {@link RecordConnector#getFailure()}). Before 1.1 this was
     *                   false only for minrows.
     */
    void connectorFinished(RecordConnector connector, long delivered, boolean succeeded);
}
