package io.github.xandoid.javapeppers.aleppo.source;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

import java.util.Vector;

/**
 * Combines several sources record by record: each record it returns joins the
 * next record of every source (the fields of each, in turn). It doesn't
 * compare keys, so the sources must line up, and it stops when any source runs
 * out.
 *
 * @author gfa
 */
public class AggregateSource extends RecordSource {

    /**
     * Closes all of the underlying record sources.
     */
    @Override
    public boolean closeSource() {
        boolean retval = false;
        if (sources != null) {
            for (RecordSource source : sources) {
                source.closeSource();
            }
            retval = true;
        }
        return retval;
    }

    @Override
    public RecordCapsule getCurrentRecord() {
        RecordCapsule retval = null;
        if (sources != null) {
            for (RecordSource source : sources) {
                retval = combine(retval, source.getCurrentRecord());
            }
        }
        return retval;
    }

    @Override
    public RecordCapsule getHeaderRecord() {
        RecordCapsule retval = null;
        if (sources != null) {
            for (RecordSource source : sources) {
                retval = combine(retval, source.getHeaderRecord());
            }
        }
        return retval;
    }

    @Override
    public RecordCapsule getNextRecord() {
        RecordCapsule retval = null;
        boolean finished = false;
        if (sources != null) {

            for (RecordSource source1 : sources) {
                if (source1.getNextRecord() == null) {
                    finished = true;
                    retval = null;
                    break;
                }
            }
            if (!finished) {
                for (RecordSource source : sources) {
                    logger.debug(source.getCurrentRecord());
                    retval = combine(retval, source.getCurrentRecord());
                }
            }
        }
        return retval;
    }


    public boolean initialize(Object[] args) {
        boolean retval = false;
        if (args != null && args.length > 0 && args[0] instanceof RecordSource) {
            sources = new Vector<>(args.length);
            for (Object arg : args) {
                if (arg instanceof RecordSource) {
                    sources.add((RecordSource) arg);
                    logger.debug("Adding record source" + arg.toString());
                } else {
                    sources.clear();
                    retval = false;
                    break;
                }
                retval = true;
            }
        }

        return retval;
    }

    @Override
    public boolean reset() {
        boolean retval = false;
        if (sources != null) {
            for (RecordSource source : sources) {
                source.reset();
            }
            retval = true;
        }
        return retval;
    }

    protected RecordCapsule combine(RecordCapsule current, RecordCapsule append) {
        RecordCapsule retval = current;

        if (retval == null) {
            retval = append;
        } else {
            for (int i = 0; i < append.getFieldCount(); i++) {
                current.addDataCapsule(append.getField(i), false);
            }
        }
        return retval;
    }

    public boolean setSource(RecordSource src) {
        boolean retval = false;
        if (sources == null) {
            sources = new Vector<>();
            retval = sources.add(src);
        } else {
            sources.add(src);
        }

        return retval;
    }

    protected Vector<RecordSource> sources = null;
    protected Object delim = new String();


    public Object[] getCurrentRecordNoKey() {
        return null;
    }

    public Object getHeaderRecordNoKeys() {
        return null;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("AggregateSource");

    /** Takes no settings (it isn't given its element's attributes). */
    @Override
    public Settings settings() {
        return Settings.NONE; // its sources are configured, not the aggregator
    }
}
