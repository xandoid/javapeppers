package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

/**
 * Describes a record's fields as a format file, which ParserFactory reads, so
 * the file a flow writes can be parsed again later. See buildRecord for the
 * layout.
 */
public class SpecificationBuilder extends NullBuilder {

    /**
     * @param delimiter separates the values on each line; null means a comma,
     *                  which is what ParserFactory reads
     */
    public SpecificationBuilder(String delimiter) {
        if (delimiter != null) {
            this.delimiter = delimiter;
        }
    }

    /**
     * Describes the record's fields in the format-file layout ParserFactory
     * reads, one line per field:
     * <pre>name, type, is-key, start, length</pre>
     * Start positions count from 1 and follow from the lengths, so the same
     * file drives a fixed-format parser (all five values) or a delimited one
     * (the first three). Type, length and is-key come from the field's
     * typeName, length and isKey metadata (CHARACTER and false if absent). A
     * length that is missing, below 1 (a delimited parser records -1) or not a
     * number is FixedFormatBuilder's default of 10, so the file matches what
     * FixedFormatBuilder writes. (It used to be 1 if missing and was written
     * as -1 if -1, which a fixed-format parser rejects.)
     * A field with no SQL type carries its Java class name as typeName (set
     * by DataCapsule), which is translated to the nearest SQL type.
     * (This used to write name, type, position, start, length, position,
     * is-key, which the parsers misread.)
     */
    @Override
    public Object buildRecord(RecordCapsule rc) {
        String retval = null;
        if (rc != null) {
            int start = 1;
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < rc.getFieldCount(); i++) {
                DataCapsule dc = rc.getField(i);
                if (dc == null) {
                    continue;
                }
                Object typeName = dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY);
                int len = FixedFormatBuilder.lengthOf(dc);
                boolean isKey = dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_ISKEY_KEY) != null && Boolean.parseBoolean(dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_ISKEY_KEY).toString());

                sb.append(dc.getName())
                        .append(delimiter).append(sqlTypeName(typeName))
                        .append(delimiter).append(isKey)
                        .append(delimiter).append(start)
                        .append(delimiter).append(len)
                        .append("\n");
                start += len;
            }
            if (sb.length() > 0) {
                retval = sb.toString();
            }
        }
        return retval;
    }

    /** A SQL type name for the spec: SQL names pass through; Java class names are translated. */
    private static String sqlTypeName(Object typeName) {
        if (typeName == null) {
            return "CHARACTER";
        }
        String name = typeName.toString();
        return switch (name) {
            case "java.lang.Integer", "java.lang.Long", "java.lang.Short" -> "INTEGER";
            case "java.math.BigDecimal", "java.lang.Float", "java.lang.Double" -> "DECIMAL";
            case "java.sql.Date" -> "DATE";
            case "java.sql.Timestamp" -> "TIMESTAMP";
            default -> name.contains(".") ? "CHARACTER" : name;
        };
    }

    protected String delimiter = ",";

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("SpecificationBuilder");

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("delimiter", "the separator between the values of each line", ","));
    }
}
