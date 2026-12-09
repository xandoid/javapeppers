package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.FlowNode;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.db.DbUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The base of parsers that take their records' layout from a format file:
 * each field's name, position, type and whether it is part of the key
 * (see {@link ParserFactory}).
 * <p>
 * Both parsers convert a field's text to its type the same way, with
 * {@link #convert(FieldSpecification, String)}.
 */
public abstract class LayoutRecordParser extends FlowNode implements RecordParser {

    /** Adds a field to the end of the layout. */
    public boolean addField(FieldSpecification field) {
        fields.add(field);
        return true;
    }

    /** The layout's fields, in order; the list can't be changed. */
    public List<FieldSpecification> getFields() {
        return Collections.unmodifiableList(fields);
    }

    /**
     * Adds a field's value to a record, with the field's metadata (type, type
     * name, length, position and whether it is a key), unless the field is a
     * dummy (its name starts with "dummy"), which is skipped.
     *
     * @param record The record being built.
     * @param field  The field's specification.
     * @param text   The field's text from the line, or null; converted with
     *               {@link #convert(FieldSpecification, String)}.
     */
    protected void addField(RecordCapsule record, FieldSpecification field, String text) {
        if (field.getName() != null && field.getName().startsWith("dummy")) {
            return;
        }
        DataCapsule dc = new DataCapsule(field.getName(), convert(field, text));
        dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_SQL_TYPE_KEY, field.getType());
        dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY, field.getLength());
        dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY, field.getTypeName());
        dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_POSITION_KEY, field.getField_num() + 1);
        dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_ISKEY_KEY, field.isKey());
        record.addDataCapsule(dc, field.isKey());
    }

    /**
     * Converts a field's text to the field's type. Blank text is null, and the
     * text is trimmed before it is converted to any type but text (the parser
     * decides how text is trimmed). By type:
     * <ul>
     * <li>TINYINT, SMALLINT, INTEGER, BIGINT: an Integer, or a Long or
     * BigInteger if it doesn't fit (a fractional part is dropped);</li>
     * <li>FLOAT, REAL: a Float; DOUBLE: a Double;</li>
     * <li>DECIMAL, NUMERIC: a BigDecimal, keeping every digit;</li>
     * <li>DATE: a java.sql.Date from yyyy-mm-dd (anything after it, such as a
     * time, is ignored);</li>
     * <li>TIME: a java.sql.Time from hh:mm:ss, or from the time of a timestamp;</li>
     * <li>TIMESTAMP: a java.sql.Timestamp from yyyy-mm-dd hh:mm:ss, with any
     * single character between the parts (so DB2's yyyy-mm-dd-hh.mm.ss too);</li>
     * <li>BOOLEAN: true or false, in any case;</li>
     * <li>anything else: the text as given.</li>
     * </ul>
     * Text that doesn't fit the type is null, with a warning the first time
     * for each field. A lone "." in a number field is null without a warning
     * (some fixed-format files write null that way).
     *
     * @param field The field, for its type and name.
     * @param text  The field's text from the record, or null.
     * @return The value, or null.
     */
    protected Object convert(FieldSpecification field, String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        String t = text.trim();
        try {
            switch (field.getType()) {
                case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT:
                    return t.equals(".") ? null : parseInteger(t);
                case Types.FLOAT, Types.REAL:
                    return t.equals(".") ? null : Float.valueOf(t);
                case Types.DOUBLE:
                    return t.equals(".") ? null : Double.valueOf(t);
                case Types.DECIMAL, Types.NUMERIC:
                    return t.equals(".") ? null : new BigDecimal(t);
                case Types.DATE:
                    if (DATE.matcher(t).lookingAt()) {
                        return java.sql.Date.valueOf(t.substring(0, 10));
                    }
                    break;
                case Types.TIME:
                    if (TIME.matcher(t).matches()) {
                        return java.sql.Time.valueOf(t);
                    }
                    if (TIMESTAMP.matcher(t).lookingAt()) {
                        return DbUtil.parseDB2TimeString(t);
                    }
                    break;
                case Types.TIMESTAMP:
                    if (TIMESTAMP.matcher(t).lookingAt()) {
                        return DbUtil.parseTimestampString(t);
                    }
                    break;
                case Types.BOOLEAN:
                    if (t.equalsIgnoreCase("true") || t.equalsIgnoreCase("false")) {
                        return Boolean.valueOf(t);
                    }
                    break;
                default:
                    return text;
            }
        } catch (IllegalArgumentException e) {
            // NumberFormatException, or a date or time out of range; warned below.
        }
        if (warned.add(field.getName())) {
            logger.warn("field " + field.getName() + ": \"" + t + "\" isn't a valid " + typeName(field)
                    + " value, so it is read as null (this is said once per field)");
        }
        return null;
    }

    private static String typeName(FieldSpecification field) {
        String name = field.getTypeName();
        return name == null || name.isBlank() ? "type " + field.getType() : name;
    }

    /**
     * Parses a whole number exactly: an Integer when it fits, otherwise a Long
     * (or BigInteger). A fractional part is dropped.
     */
    static Number parseInteger(String s) {
        BigInteger value = new BigDecimal(s.trim()).toBigInteger();
        if (value.bitLength() < 32) {
            return value.intValue();
        }
        if (value.bitLength() < 64) {
            return value.longValue();
        }
        return value;
    }

    private static final Pattern DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");
    private static final Pattern TIME = Pattern.compile("\\d{2}:\\d{2}:\\d{2}");
    private static final Pattern TIMESTAMP = Pattern.compile("\\d{4}\\D\\d{2}\\D\\d{2}\\D\\d{2}\\D\\d{2}\\D\\d{2}");

    /** The fields already warned about, so a bad column isn't reported on every record. */
    private final Set<String> warned = new HashSet<>();

    protected ArrayList<FieldSpecification> fields = new ArrayList<>();

    private static final Logger logger = LogManager.getLogger(LayoutRecordParser.class);
}
