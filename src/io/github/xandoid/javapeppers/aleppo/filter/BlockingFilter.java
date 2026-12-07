/**
 *
 */

package io.github.xandoid.javapeppers.aleppo.filter;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

/**
 * This is a simple filter that just acts like a black hole and does
 * not allow any objects to pass through.  This can be useful for testing
 * sources and other filters.
 *
 * @author gfa
 */
public final class BlockingFilter extends RecordFilter {

    /**
     * Does not permit any records to be emitted from this record processing step.
     *
     * @return Always returns a null Object.
     */
    @Override
    protected final RecordCapsule filterRecord(RecordCapsule o) {

        logger.debug(AleppoMessages.getString("BlockingFilter.1") + o); //$NON-NLS-1$

        return null;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("BlockingFilter");

    /** Takes no settings. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
