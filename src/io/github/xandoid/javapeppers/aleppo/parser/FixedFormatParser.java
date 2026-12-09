package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Types;

/**
 * Parses fixed-width text: each line becomes a record, with each field cut from
 * its position and length and converted to its type, as the format file named
 * by the file setting gives them.
 */
public class FixedFormatParser extends KeyedRecordParser {

    public boolean addField(FieldSpecification field) {
        fields.add(field);
        return true;
    }

    public RecordCapsule parseRecord(Object input) {
        RecordCapsule r = null;
        if (input instanceof String) {
            r = new RecordCapsule("record", "record");
            for (FieldSpecification fs : fields) {
                String temp = null;
                logger.debug(fs.getStart_pos() + ":" + fs.getLength() + ":" + fs.getType());
                // Parse the fixed length section of the record and trim any
                // leading or trailing blanks.
                Object data = null;
                // >= so a field ending exactly at the end of the line is read too.
                if (((String) input).length() >= fs.getStart_pos() - 1 + fs.getLength()) {
                    temp = ((String) input).substring(fs.getStart_pos() - 1, fs.getStart_pos() - 1 + fs.getLength()).trim();
                    if (temp.length() > 0) {
                        switch (fs.getType()) {

                            case Types.INTEGER:
                                try {
                                    data = parseInteger(temp);
                                } catch (NumberFormatException nfe) {
                                    if (temp.trim().equals(".")) {
                                        logger.debug("Treating . as null entry");
                                    } else {
                                        logger.error(nfe.toString());
                                    }
                                }
                                break;
                            // Convert decimal values to float so that we
                            //	can normalize the format.
                            case Types.DECIMAL:
                                // BigDecimal keeps every digit; Float kept only about 7.
                                data = new BigDecimal(temp);
                                break;
                            default:
                                data = temp;
                        }
                    }
                }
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

    /**
     * Parses a whole number exactly: an Integer when it fits, otherwise a Long
     * (or BigInteger). A fractional part is truncated, as before. (This used to
     * go through Float, which lost digits above 16,777,216.)
     */
    private static Number parseInteger(String s) {
        BigInteger value = new BigDecimal(s.trim()).toBigInteger();
        if (value.bitLength() < 32) {
            return value.intValue();
        }
        if (value.bitLength() < 64) {
            return value.longValue();
        }
        return value;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("FixedFormatParser");

    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("file", "the format file giving each field's name, type, position and length").file());
    }
}
