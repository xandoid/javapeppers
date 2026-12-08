package io.github.xandoid.javapeppers.aleppo.transform;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

/**
 * Assigns each record to one of a number of splits by hashing a field's value
 * (or the part of it from start to end), and adds the split number as a field
 * named split. Records with the same value always get the same split.
 */
public class HashSplitGenerator extends RecordTransform {

    @Override
    public RecordCapsule doTransform(RecordCapsule input) {
        if (!initialized) {
            initialized = doInitialization();
        }
        if (initialized) {
            if (input.getField(field) != null && !input.getField(field).isNull()) {
                String value = input.getField(field).getData().toString();
                int start = 0;
                int end = value.length();
                if (pmap.containsKey("start") && pmap.containsKey("end")) {
                    start = Integer.parseInt((String) pmap.get("start"));
                    int temp_end = Integer.parseInt((String) pmap.get("end"));
                    if (end > temp_end) {
                        end = temp_end;
                    }
                }
                byte[] hex = MiscUtil.encodeHexBytes(value.substring(start, end).getBytes());
                int hashtotal = 0;
                for (int i = 0; i < hex.length; i++) {
                    hashtotal += (int) hex[i] + i;
                }
                int split = hashtotal % splits;
                input.addDataCapsule(new DataCapsule("split", split), false);
            }
        }

        return input;
    }

    @Override
    public boolean doInitialization() {
        boolean retval = true;
        if (pmap.containsKey(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FIELD)) {
            field = (String) pmap.get(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FIELD);

        } else {
            logger.error("Unable to initialize HashSplitGenerator: Missing field parameter.");
            retval = false;
        }
        if (pmap.containsKey("splits")) {
            splits = Integer.parseInt((String) pmap.get("splits"));
        } else {
            logger.error("Unable to initialize HashSplitGenerator: Missing splits parameter.");
            retval = false;
        }
        return retval;
    }

    protected String field = null;
    protected int splits = 0;
    protected boolean initialized = false;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("HashSplitGenerator");

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("field", "the field to hash"),
                required("splits", "how many splits").count(),
                optional("start", "where the hashed part of the value starts").count(),
                optional("end", "where it ends").count());
    }
}
