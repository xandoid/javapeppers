package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

import java.util.ArrayList;
import java.util.List;

/**
 * Parses delimited text: each line becomes a record with a field per value.
 * <p>
 * The delimiter setting gives the separator, taken as it is written (not as a
 * regular expression); \t means a tab, and a backslash before any other
 * character means that character. A value in double quotes may contain the
 * delimiter, and "" inside it stands for one quote, as in CSV. Unquoted
 * values are trimmed; quoted values keep their spaces. A blank value is null.
 * <p>
 * A format file (the file setting) names, types and keys the fields; values
 * are converted to their types as {@link LayoutRecordParser#convert} says,
 * and fields named dummy... are skipped. Without one, the fields are named
 * FIELD1, FIELD2 and so on, hold text, and none is a key.
 */
public class DelimiterParser extends LayoutRecordParser {

    /** A parser for comma-separated values (as in a config, where its delimiter setting can change that). */
    public DelimiterParser() {
        this(",");
    }

    /**
     * @param delimiter The separator between values, as described above; null
     *                  or empty means a comma.
     */
    public DelimiterParser(String delimiter) {
        if (delimiter != null && !delimiter.isEmpty()) {
            this.delimiter = unescape(delimiter);
        }
    }

    public RecordCapsule parseRecord(Object input) {
        RecordCapsule retval = null;

        logger.debug("Input record:" + input);

        if (input instanceof String line && !line.isEmpty()) {
            List<String> tokens = split(line, delimiter);
            logger.debug(AleppoMessages.getString("DelimiterParser.0") + tokens.size());

            retval = new RecordCapsule("record", "record");
            if (!fields.isEmpty()) {
                for (FieldSpecification field : fields) {
                    if (field.getName().startsWith("dummy")) {
                        continue;
                    }
                    // A line may have fewer values than the layout; the rest are null.
                    String text = field.getField_num() < tokens.size() ? tokens.get(field.getField_num()) : null;
                    DataCapsule dc = new DataCapsule(field.getName(), convert(field, text));
                    retval.addDataCapsule(dc, field.isKey());
                    dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_SQL_TYPE_KEY, field.getType());
                    dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY, field.getLength());
                    dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY, field.getTypeName());
                    dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_POSITION_KEY, field.getField_num() + 1);
                    dc.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_ISKEY_KEY, field.isKey());
                }
            } else {
                for (int i = 0; i < tokens.size(); i++) {
                    String value = tokens.get(i);
                    retval.addDataCapsule(new DataCapsule("FIELD" + (i + 1), value.isBlank() ? null : value), false);
                }
            }
        }
        return retval;
    }

    /**
     * Splits a line at each delimiter outside double quotes, in one pass. A
     * value whose first non-blank character is a quote runs to the matching
     * quote ("" inside it is one quote); anything between that quote and the
     * next delimiter is kept after it. A quote anywhere else is an ordinary
     * character. A quote that is never closed takes the rest of the line.
     * Unquoted values are trimmed; a quoted value keeps its spaces. A line
     * ending in a delimiter ends with an empty value.
     */
    static List<String> split(String line, String delimiter) {
        List<String> values = new ArrayList<>();
        StringBuilder value = new StringBuilder();
        int i = 0;
        int n = line.length();
        while (true) {
            // Look past leading blanks for an opening quote.
            int j = i;
            while (j < n && (line.charAt(j) == ' ' || line.charAt(j) == '\t') && !line.startsWith(delimiter, j)) {
                j++;
            }
            boolean quoted = j < n && line.charAt(j) == '"';
            if (quoted) {
                i = j + 1;
                while (i < n) {
                    char c = line.charAt(i);
                    if (c == '"') {
                        if (i + 1 < n && line.charAt(i + 1) == '"') {
                            value.append('"');
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    value.append(c);
                    i++;
                }
            }
            // The rest of the value, up to the next delimiter.
            int next = line.indexOf(delimiter, i);
            int stop = next < 0 ? n : next;
            String rest = line.substring(Math.min(i, stop), stop);
            values.add(quoted ? value.append(rest.strip()).toString() : rest.strip());
            value.setLength(0);
            if (next < 0) {
                return values;
            }
            i = next + delimiter.length();
        }
    }

    /** Turns \t into a tab and a backslash before anything else into that character. */
    static String unescape(String delimiter) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < delimiter.length(); i++) {
            char c = delimiter.charAt(i);
            if (c == '\\' && i + 1 < delimiter.length()) {
                char next = delimiter.charAt(++i);
                sb.append(next == 't' ? '\t' : next);
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("DelimiterParser");

    public static final String DEFAULT_DELIMITER = ",";
    public static final String TAB_DELIMITER = "\t";
    public static final String PIPE_DELIMITER = "|";
    public static final String COMMA_DELIMITER = ",";

    private String delimiter = DEFAULT_DELIMITER;

    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("delimiter", "the separator between values, as written (\\t for a tab); values in double quotes may contain it", ","),
                optional("file", "a format file naming and typing the fields").file());
    }
}
