package io.github.xandoid.javapeppers.aleppo.filter;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

import java.util.Random;

/**
 * The RandomPercentageFilter allows some percentage of records (selected
 * randomly) to pass through unchanged and blocks the rest of the records from
 * passing through.
 *
 * @author gfa
 * @see io.github.xandoid.javapeppers.aleppo.filter.BlockingFilter
 */
public class RandomPercentageFilter extends RecordFilter {

    /**
     * Reads the percentage of records to pass, from the pct setting (0 to 100).
     */
    public boolean doInitialization() {
        boolean retval = false;
        if (pmap.containsKey(AleppoConstants.ALEPPO_FILTER_PCT_KEY)) {

            filterPct = Integer.parseInt((String) pmap.get(AleppoConstants.ALEPPO_FILTER_PCT_KEY));
            if (filterPct >= 0 && filterPct <= 100) {
                logger.debug(AleppoMessages.getString("RandomPercentageFilter.0") + filterPct);
                initialized = true;
                retval = true;
            } else {
                logger.error(AleppoMessages.getString("RandomPercentageFilter.1") + filterPct);
                retval = false;
            }
        }
        return retval;
    }

    /**
     * Passes each record with the probability given by the pct setting, so the
     * share of records passed approaches that percentage as the number of
     * records grows. Which records pass is random: running the same records
     * through again passes a different selection.
     */
    @Override
    protected synchronized RecordCapsule filterRecord(RecordCapsule input) {

        RecordCapsule retval = input;
        if (input != null && initialized) {
            if (rangen != null) {
                // Pass each record independently with probability pct/100.
                // (A feedback term here used to pull the rate toward 50%, and
                // a pct of 90 or more used to pass everything.)
                if (rangen.nextDouble() >= filterPct / 100.0) {
                    logger.debug(AleppoMessages.getString("RandomPercentageFilter.2") + input.toString());
                    retval = null;
                } else {
                    logger.debug(AleppoMessages.getString("RandomPercentageFilter.3") + input.toString());
                }
            }
        }
        return retval;
    }

    // Set default value to allow all records to pass through.
    protected int filterPct = 100;

    protected Random rangen = new Random();

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("RandomPercentageFilter");

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("pct", "the percentage of records to pass, 0 to 100", "100").count());
    }
}
