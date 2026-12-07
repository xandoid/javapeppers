package io.github.xandoid.javapeppers.aleppo.builder;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

/**
 * Converts a RecordCapsule into one line of CSV, quoted as RFC 4180 describes.
 * Unlike DelimiterBuilder, values are written exactly as they are (not
 * trimmed), and any value that would otherwise be misread is quoted:
 * <ul>
 * <li>A value is quoted if it contains the delimiter, a double quote, a
 * carriage return or a line feed, or if it starts or ends with whitespace.
 * Double quotes inside a quoted value are doubled ({@code He said "hi"}
 * becomes {@code "He said ""hi"""}).</li>
 * <li>A null value is written as an empty field.</li>
 * <li>The header row holds the field names, quoted the same way.</li>
 * <li>Every row, including the header, ends with the line ending.</li>
 * </ul>
 * Parameters, as attributes of the builder element in a dataflow config:
 * <ul>
 * <li>{@code delimiter}: the separator, "," by default; {@code \t} means a
 * tab. It can't contain a double quote, CR or LF.</li>
 * <li>{@code quote_all}: "true" to quote every value, not only those that
 * need it. Null values stay empty.</li>
 * <li>{@code line_ending}: "lf" (the default) or "crlf", as RFC 4180 specifies
 * and some spreadsheet programs expect.</li>
 * </ul>
 * Quoting keeps values intact; it doesn't stop a spreadsheet from treating a
 * value that starts with =, +, - or @ as a formula.
 */
public class CsvBuilder extends RecordBuilder {

    /** A builder with the defaults: comma delimiter, minimal quoting, LF line endings. */
    public CsvBuilder() {
    }

    /**
     * A builder with the given delimiter and otherwise the defaults.
     *
     * @throws IllegalArgumentException if the delimiter is empty or contains a
     *                                  double quote, CR or LF
     */
    public CsvBuilder(String delimiter) {
        if (!setDelimiter(delimiter)) {
            throw new IllegalArgumentException("Not a usable CSV delimiter: " + delimiter);
        }
    }

    /**
     * Reads delimiter, quote_all and line_ending from the parameters.
     *
     * @return false if a parameter has an unusable value (that setting keeps its default)
     */
    @Override
    public boolean doInitialization() {
        boolean retval = true;
        if (pmap == null) {
            return retval;
        }
        Object d = pmap.get("delimiter");
        if (d != null && !setDelimiter(d.toString())) {
            logger.error("Not a usable CSV delimiter: " + d + "; using \"" + delimiter + "\"");
            retval = false;
        }
        Object q = pmap.get("quote_all");
        if (q != null) {
            quoteAll = Boolean.parseBoolean(q.toString().trim());
        }
        Object le = pmap.get("line_ending");
        if (le != null) {
            String v = le.toString().trim();
            if (v.equalsIgnoreCase("crlf")) {
                lineEnding = "\r\n";
            } else if (v.equalsIgnoreCase("lf")) {
                lineEnding = "\n";
            } else {
                logger.error("line_ending must be lf or crlf, not " + v);
                retval = false;
            }
        }
        return retval;
    }

    /** @return the record's values as one CSV row, ending with the line ending */
    @Override
    public Object buildRecord(RecordCapsule r) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < r.getFieldCount(); i++) {
            if (i > 0) {
                sb.append(delimiter);
            }
            DataCapsule field = r.getField(i);
            if (field != null && !field.isNull()) {
                appendValue(sb, String.valueOf(field.getData()));
            }
        }
        return sb.append(lineEnding).toString();
    }

    /** @return the field names as one CSV row, or "" for a missing or empty record */
    @Override
    public Object buildHeader(RecordCapsule r) {
        if (r == null || r.getFieldCount() == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < r.getFieldCount(); i++) {
            if (i > 0) {
                sb.append(delimiter);
            }
            appendValue(sb, r.getField(i).getName());
        }
        return sb.append(lineEnding).toString();
    }

    /** Appends a value, quoted if it needs to be (or if quote_all is set). */
    private void appendValue(StringBuilder sb, String value) {
        if (quoteAll || needsQuotes(value)) {
            sb.append('"').append(value.replace("\"", "\"\"")).append('"');
        } else {
            sb.append(value);
        }
    }

    private boolean needsQuotes(String value) {
        if (value.isEmpty()) {
            return false;
        }
        return value.contains(delimiter)
                || value.indexOf('"') >= 0
                || value.indexOf('\r') >= 0
                || value.indexOf('\n') >= 0
                || Character.isWhitespace(value.charAt(0))
                || Character.isWhitespace(value.charAt(value.length() - 1));
    }

    private boolean setDelimiter(String d) {
        if (d == null) {
            return false;
        }
        String v = d.replace("\\t", "\t");
        if (v.isEmpty() || v.indexOf('"') >= 0 || v.indexOf('\r') >= 0 || v.indexOf('\n') >= 0) {
            return false;
        }
        delimiter = v;
        return true;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("CsvBuilder");

    private String delimiter = ",";
    private boolean quoteAll = false;
    private String lineEnding = "\n";

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("delimiter", "the separator; \\t means a tab", ","),
                optional("quote_all", "true to quote every value, not only those that need it", "false").flag(),
                optional("line_ending", "the line ending after each record", "lf").oneOf("lf", "crlf"));
    }
}
