/**
 * The io.github.xandoid.javapeppers.aleppo.connector package provides the core classes that move the data
 * through the the data/process flow.
 * <p>
 * The RecordConnector class basically just has a simple function.  It requests a
 * payload record from a source, passes the payload to each of the processing nodes
 * and then passes the payload to one or more destinations.
 * <p>
 * The ConnectorMultiplexer runs several RecordConnectors together (pairing
 * sources with destinations, or fanning sources in or destinations out) and
 * says when all of them have finished. It is for Java code: a dataflow config
 * names a RecordConnector (or a subclass) for each of its connectors.
 *
 * @author Gary Anderson
 */
package io.github.xandoid.javapeppers.aleppo.connector;