package io.github.xandoid.javapeppers.aleppo.connector;

/**
 * Told when every connector a ConnectorMultiplexer started has finished.
 */
@FunctionalInterface
public interface MultiplexListener {

    void allConnectorsFinished(ConnectorMultiplexer multiplexer);
}
