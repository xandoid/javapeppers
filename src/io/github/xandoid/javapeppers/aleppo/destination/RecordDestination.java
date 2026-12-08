package io.github.xandoid.javapeppers.aleppo.destination;

import io.github.xandoid.javapeppers.aleppo.builder.RecordBuilder;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.writer.DestinationWriter;
import org.apache.logging.log4j.LogManager;

import java.util.Properties;

/**
 * Where a connector's records go: a builder formats each record and a writer
 * writes it. It counts the records and stops at a maximum, if one is set.
 */
public class RecordDestination {

    /**
     * Sets the writer and builder of the destination.
     *
     * @param w The DestinationWriter that writes the records. If null, a
     *          io.github.xandoid.javapeppers.aleppo.writer.NullWriter is used.
     * @param b The RecordBuilder that formats each record for the writer. If
     *          null, a io.github.xandoid.javapeppers.aleppo.builder.NullBuilder
     *          is used.
     * @return true if there were no errors.
     */
    public boolean initialize(DestinationWriter w, RecordBuilder b) {

        boolean retval = true;

        // Set the writer
        if (w == null) {
            retval = retval && setDestinationWriter(new io.github.xandoid.javapeppers.aleppo.writer.NullWriter());
            logger.debug("null object passed for writer, " + "instantiating a io.github.xandoid.javapeppers.aleppo.writer.NullWriter object.");
        } else {
            retval = retval && setDestinationWriter(w);
            logger.debug("Initializing destination with writer: " + w.toString());
        }
        // Set the builder
        if (b == null) {
            retval = retval && setRecordBuilder(new io.github.xandoid.javapeppers.aleppo.builder.NullBuilder());
            logger.debug("null object passed for builder, " + "instantiating a io.github.xandoid.javapeppers.aleppo.builder.NullBuilder object.");
        } else {
            retval = retval && setRecordBuilder(b);
            logger.debug("Initializing destination with writer: " + w.toString());
        }

        return retval;
    }

    /**
     * This method resets the writer component of the destination and resets the
     * record counter to zero.
     *
     * @return true if the reset was successful.
     */
    public boolean resetDestination() {
        boolean retval = false;

        if (dest_writer != null) {
            retval = dest_writer.reset();
            reccount = 0L;
        }

        return retval;
    }

    /**
     * Closes the writer component. For instance, in the case of a file writer,
     * it is expected that the file will be closed.
     *
     * @return true if the writer is closed successfully.
     */
    public boolean closeDestination() {
        boolean retval = false;
        if (dest_writer != null) {
            retval = dest_writer.close();
        }
        return retval;
    }

    /**
     * Builds a header from the record (with the builder's buildHeader) and
     * writes it, before any records.
     *
     * @param record A record whose fields name the columns.
     * @return true if the header is processed.
     */
    public boolean setHeaderRecord(RecordCapsule record) {
        boolean retval = false;
        if (builder != null) {
            Object temp = builder.buildHeader(record);
            retval = doOutput(temp);
        }
        return retval;
    }

    /**
     * Returns the number of records that have been processed to this
     * destination since initialization or the last reset.
     *
     * @return The number of records processed.
     */
    public synchronized long getRecordCount() {
        return reccount;
    }

    /**
     * Requests that the incoming RecordCapsule be converted to an output format
     * and written to the destination target.
     *
     * @param record The incoming RecordCapsule object.
     * @return true if the record was successfully written or if the maximum
     * number of records have already been output.
     */
    public boolean setRecord(RecordCapsule record) {
        boolean retval = false;

        // Limit the output to the maximum, but return true if the limit is
        // exceeded. (Is this the correct logic?)
        if (reccount < maxreccount) {
            Object temp = null;
            // OK to proceed if for some reason the builder is null
            if (builder != null) {
                temp = builder.buildRecord(record);
            }
            if (dest_writer != null) {
                retval = dest_writer.write(temp);
                if (retval) {
                    reccount++;
                }
            }
        } else {
            retval = true;
        }
        return retval;
    }

    /**
     * Sets the maximum number of records that may be output to the destination
     * target. This defaults to Long.MAX_VALUE if this method is not called.
     *
     * @param max The number of records you can send.
     */
    public void setMaxRecordCount(long max) {
        if (max > 0) {
            maxreccount = max;
        }
    }

    /**
     * Returns the maximum number of records that are allowed to be output to
     * the destination target.
     *
     * @return The maximum number of output records.
     */
    public long getMaxRecordCount() {
        return maxreccount;
    }

    public void setProperties(Properties p) {
        if (dest_writer != null) {
            dest_writer.setProperties(p);
        }
        if (builder != null) {
            builder.setProperties(p);
        }
    }

    // Specifies the destination writer.
    protected boolean setDestinationWriter(DestinationWriter w) {
        dest_writer = w;
        w.activate();
        return true;
    }

    protected boolean setRecordBuilder(RecordBuilder bldr) {
        builder = bldr;
        return true;
    }

    // Request output to the target destination. (Is it ok to allow
    // a null output item?  I think it probably is)
    private boolean doOutput(Object output) {
        boolean retval = false;
        if (dest_writer != null) {
            retval = dest_writer.write(output);
        }
        return retval;
    }

    protected DestinationWriter dest_writer = null;
    protected RecordBuilder builder = null;
    protected long reccount = 0L;
    protected long maxreccount = Long.MAX_VALUE;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("RecordDestination");
}
