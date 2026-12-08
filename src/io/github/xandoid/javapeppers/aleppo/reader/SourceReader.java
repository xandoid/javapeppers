package io.github.xandoid.javapeppers.aleppo.reader;

import io.github.xandoid.javapeppers.aleppo.common.FlowNode;

/**
 * An abstract class that has the concept of reading records from a variety
 * of different sources such as files, databases, queues, etc.
 *
 * @author gfa
 */
public abstract class SourceReader extends FlowNode {

    /**
     * Closes the source reader, leaving it in a state that doesn't allow reading
     * any more records.
     *
     * @return true if the reader was closed, otherwise false.
     */
    public abstract boolean close();

    /**
     * Resets the reader source and makes it ready for additional reads.
     *
     * @return true if the reader was reset and can be read from, otherwise false.
     */
    public abstract boolean reset();

    /**
     * Reads the next object that the reader considers a record. Note that some
     * readers read a header record on the first call; whoever provides the source
     * should know whether it has one.
     *
     * @return An Object that represents a logical record.
     */
    public abstract Object read();


}
