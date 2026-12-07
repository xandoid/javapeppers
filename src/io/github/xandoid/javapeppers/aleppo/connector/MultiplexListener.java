package io.github.xandoid.javapeppers.aleppo.connector;

/**
 * Told when every connector a MultiplexConnector started has finished.
 */
@FunctionalInterface
public interface MultiplexListener {

    void allConnectorsFinished(MultiplexConnector multiplexer);
}
