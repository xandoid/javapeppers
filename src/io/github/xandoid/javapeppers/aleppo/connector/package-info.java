/**
 * The connector package provides the core classes that move data through a
 * dataflow.
 * <p>
 * A RecordConnector requests a record from its source, passes it through each
 * of its process steps, and then hands it to one or more destinations.
 * <p>
 * The ConnectorMultiplexer runs several RecordConnectors together (pairing
 * sources with destinations, or fanning sources in or destinations out) and
 * says when all of them have finished. It is for Java code: a dataflow config
 * names a RecordConnector (or a subclass) for each of its connectors.
 *
 * @author Gary Anderson
 */
package io.github.xandoid.javapeppers.aleppo.connector;