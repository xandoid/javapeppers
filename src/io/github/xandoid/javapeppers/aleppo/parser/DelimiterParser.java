package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.db.DbUtil;
import org.apache.logging.log4j.LogManager;

import java.math.BigDecimal;
import java.sql.Types;
import java.util.Objects;

/**
 * Parses delimited text: each line becomes a record with a field per value.
 * The delimiter setting gives the separator; with a comma, values in CSV quotes
 * are unquoted. A format file (the file setting) names and types the fields;
 * without one they are named FIELD1, FIELD2 and so on.
 */
public class DelimiterParser extends KeyedRecordParser {

    /** A parser for comma-separated values (as in a config, where its delimiter setting can change that). */
    public DelimiterParser() {
        this(",");
    }

    public DelimiterParser(String delimiter) {
        if (delimiter != null && delimiter.length() > 0) {
            this.delimiter = delimiter;
            if (this.delimiter.equals("|")) {
                this.delimiter = DelimiterParser.PIPE_DELIMITER;
            }
        }
    }

    public RecordCapsule parseRecord(Object input) {
        RecordCapsule retval = null;

        logger.debug("Input record:" + input);

        if (input instanceof String && ((String) input).length() > 0) {

            String[] tokens = null;


            if (Objects.equals(this.delimiter, DelimiterParser.COMMA_DELIMITER)) {
                // Split on commas outside quotes, keeping trailing empty values,
                // then remove CSV quoting from each value.
                tokens = ((String) input).split(",(?=([^\"]*\"[^\"]*\")*[^\"]*$)", -1);
                for (int i = 0; i < tokens.length; i++) {
                    tokens[i] = unquote(tokens[i]);
                }
            } else {
                tokens = ((String) input).split(delimiter, -1);
            }

            logger.debug(AleppoMessages.getString("DelimiterParser.0") + tokens.length);

            if (tokens.length > 0) {
                int idx = 0;
                retval = new RecordCapsule("record", "record");
                Object data = null;
                if (fields.size() > 0) {
                    for (FieldSpecification field : fields) {
                        // A line may have fewer values than the layout; the rest are null.
                        String temp = field.getField_num() < tokens.length ? tokens[field.getField_num()] : null;
                        data = null;
                        if (temp != null && temp.trim().length() > 0) {
                            switch (field.getType()) {
                                case Types.INTEGER:
                                    try {
                                        data = Integer.valueOf(temp);
                                    } catch (NumberFormatException nfe) {
                                        if (temp.startsWith(".")) {
                                            data = Float.valueOf(temp);
                                            field.setType(Types.FLOAT);
                                        }
                                    }
                                    break;
                                case Types.FLOAT:
                                case Types.REAL:
                                    try {
                                        data = Float.valueOf(temp);
                                    } catch (NumberFormatException nfe) {
                                        // Null, as for a bad integer, rather than ending the flow.
                                        logger.warn("field " + field.getName() + ": \"" + temp + "\" is not a number");
                                    }
                                    break;
                                // Convert decimal values to float so that we
                                // can normalize the format.
                                case Types.DECIMAL:
                                    // BigDecimal keeps every digit; Float kept only about 7.
                                    data = new BigDecimal(temp.trim());
                                    break;
                                case Types.TIME:
                                    // hh:mm:ss, or the time of a DB2 timestamp (yyyy-mm-dd-hh.mm.ss).
                                    data = temp.trim().matches("\\d{2}:\\d{2}:\\d{2}")
                                            ? java.sql.Time.valueOf(temp.trim())
                                            : DbUtil.parseDB2TimeString(temp);
                                    break;
                                case Types.TIMESTAMP:
                                    data = DbUtil.parseTimestampString(temp);
                                    break;
                                default:
                                    data = temp.trim();
                            }
                        }
                        String fld_name = field.getName();
                        if (!fld_name.startsWith("dummy")) {
                            DataCapsule bar = new DataCapsule(field.getName(), data);

                            retval.addDataCapsule(bar, field.isKey());

                            bar.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_ISKEY_KEY, isKeyField(field.getField_num()));
                            bar.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_SQL_TYPE_KEY, field.getType());
                            bar.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY, field.getLength());
                            bar.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY, field.getTypeName());
                            bar.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_POSITION_KEY, field.getField_num() + 1);
                            bar.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_ISKEY_KEY, field.isKey());

                            logger.debug(field.getType());
                            logger.debug(field.getTypeName());
                            logger.debug(field.getField_num());
                            logger.debug(field.getLength());
                            logger.debug(field.isKey());
                        }

                    }
                } else {
                    int fieldnum = 1;
                    while (idx < tokens.length) {

                        String token = tokens[idx];
                        if (token.length() == 0) {
                            token = null;
                        }
                        DataCapsule bar = new DataCapsule("FIELD" + fieldnum++, token);
                        retval.addDataCapsule(bar, isKeyField(idx++));
                    }
                }
            }
        }
        return retval;
    }

    /** Removes surrounding CSV quotes from a value and turns "" back into ". */
    private static String unquote(String value) {
        String v = value.trim();
        if (v.length() >= 2 && v.startsWith("\"") && v.endsWith("\"")) {
            return v.substring(1, v.length() - 1).replace("\"\"", "\"");
        }
        return value;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("DelimiterParser");

    public static final String DEFAULT_DELIMITER = ",";
    public static final String TAB_DELIMITER = "\\t";
    public static final String PIPE_DELIMITER = "\\|";
    public static final String COMMA_DELIMITER = ",";

    private String delimiter = DEFAULT_DELIMITER;

    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("delimiter", "the separator between values; with , values in CSV quotes are unquoted"),
                optional("file", "a format file naming and typing the fields").file());
    }
}
