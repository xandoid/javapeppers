package io.github.xandoid.javapeppers.aleppo.parser;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;


/**
 * Parses fixed-width text: each line becomes a record, with each field cut from
 * its position and length, as the format file named by the file setting gives
 * them, trimmed, and converted to its type as {@link LayoutRecordParser#convert}
 * says. Positions count characters, from 1.
 * <p>
 * A line that ends partway through a field (trailing spaces are often
 * stripped) gives the part that is there; a field that starts after the end
 * of the line is null. Fields named dummy... are skipped, and a blank line
 * gives no record.
 */
public class FixedFormatParser extends LayoutRecordParser {

    public RecordCapsule parseRecord(Object input) {
        if (!(input instanceof String line) || line.isBlank()) {
            return null;
        }
        RecordCapsule r = new RecordCapsule("record", "record");
        for (FieldSpecification fs : fields) {
            int start = fs.getStart_pos() - 1;
            // (Before, a field cut short by the end of the line was null.)
            String text = start < line.length()
                    ? line.substring(start, Math.min(line.length(), start + fs.getLength())).trim()
                    : null;
            addField(r, fs, text);
        }
        return r;
    }

    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("file", "the format file giving each field's name, type, position and length").file());
    }
}
