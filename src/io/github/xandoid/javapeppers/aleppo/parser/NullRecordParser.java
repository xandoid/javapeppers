package io.github.xandoid.javapeppers.aleppo.parser;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.FlowNode;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

/**
 * Wraps whatever the reader read, unchanged, in a record: one field (named by
 * the field setting, "data" by default) in a record named by the record
 * setting ("record").
 */
public class NullRecordParser extends FlowNode implements RecordParser {

    public RecordCapsule parseRecord(Object input) {
        RecordCapsule retval = null;
        logger.debug("Parsing: " + input);
        if (input != null) {
            if (input instanceof RecordCapsule) {
                retval = (RecordCapsule) input;
            } else {
                String recname = "record";
                String fieldname = "data";
                if (pmap != null && pmap.containsKey(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_RECORD)) {
                    recname = (String) pmap.get(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_RECORD);
                }
                if (pmap != null && pmap.containsKey(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FIELD)) {
                    fieldname = (String) pmap.get(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FIELD);
                }
                DataCapsule foo = new DataCapsule(fieldname, input);
                retval = new RecordCapsule(recname, null);
                retval.addDataCapsule(foo, false);
            }
        }
        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("NullRecordParser");

    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("record", "the name of each record", "record"),
                optional("field", "the name of the field holding what was read", "data"));
    }
}
