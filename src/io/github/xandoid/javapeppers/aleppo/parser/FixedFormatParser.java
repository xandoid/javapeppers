package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;


/**
 * Parses fixed-width text: each line becomes a record, with each field cut from
 * its position and length, as the format file named by the file setting gives
 * them, and converted to its type as {@link LayoutRecordParser#convert} says.
 */
public class FixedFormatParser extends LayoutRecordParser {

    public RecordCapsule parseRecord(Object input) {
        RecordCapsule r = null;
        if (input instanceof String) {
            r = new RecordCapsule("record", "record");
            for (FieldSpecification fs : fields) {
                logger.debug(fs.getStart_pos() + ":" + fs.getLength() + ":" + fs.getType());
                String line = (String) input;
                // A line too short for the field gives null.
                // (>= so a field ending exactly at the end of the line is read too.)
                String text = line.length() >= fs.getStart_pos() - 1 + fs.getLength()
                        ? line.substring(fs.getStart_pos() - 1, fs.getStart_pos() - 1 + fs.getLength()).trim()
                        : null;
                Object data = convert(fs, text);
                DataCapsule foo = new DataCapsule(fs.getName(), data);
                foo.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_SQL_TYPE_KEY, fs.getType());
                foo.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY, fs.getLength());
                foo.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY, fs.getTypeName());
                foo.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_POSITION_KEY, fs.getField_num() + 1);
                foo.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_ISKEY_KEY, fs.isKey());
                r.addDataCapsule(foo, fs.isKey());
            }

        }
        return r;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("FixedFormatParser");

    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("file", "the format file giving each field's name, type, position and length").file());
    }
}
