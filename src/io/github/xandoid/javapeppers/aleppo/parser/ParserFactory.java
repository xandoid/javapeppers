package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Creates delimited and fixed-format parsers, reading their format files.
 * <p>
 * A format file has one line per field, in the order of the record's values:
 * <pre>name, type, is-key[, start, length]</pre>
 * The type is a SQL type name (see {@link MiscUtil#sqlType(String)}); is-key
 * is true or false, in any case; start (counting from 1) and length are
 * required for a fixed-format parser and ignored by a delimited one. Quotes
 * are removed, and blank lines and lines starting with # are skipped.
 * <p>
 * A line that can't be read is an error naming the file and line, and no
 * parser is made: the methods return null, with the problem logged.
 */
public final class ParserFactory {

    private ParserFactory() {
    }

    /**
     * A delimited parser.
     *
     * @param delimiter  The separator between values (see {@link DelimiterParser});
     *                   null or empty means a comma.
     * @param formatFile The format file naming, typing and keying the fields,
     *                   or null or blank for none (fields FIELD1, FIELD2, ...).
     * @return The parser, or null if the format file can't be read or is wrong.
     */
    public static DelimiterParser delimited(String delimiter, String formatFile) {
        DelimiterParser parser = new DelimiterParser(delimiter);
        if (formatFile == null || formatFile.isBlank()) {
            return parser;
        }
        return readFormatFile(parser, formatFile.trim(), false) ? parser : null;
    }

    /**
     * A fixed-format parser.
     *
     * @param formatFile The format file giving each field's name, type, is-key,
     *                   start and length.
     * @return The parser, or null if the format file is missing, can't be
     * read or is wrong.
     */
    public static FixedFormatParser fixedFormat(String formatFile) {
        if (formatFile == null || formatFile.isBlank()) {
            logger.error("A fixed-format parser needs a format file (its file setting)");
            return null;
        }
        FixedFormatParser parser = new FixedFormatParser();
        return readFormatFile(parser, formatFile.trim(), true) ? parser : null;
    }

    /**
     * Reads a format file's lines into the parser's fields.
     *
     * @param fixed true for a fixed-format parser, whose every field needs a
     *              start and length of 1 or more.
     * @return false, with the problem logged, if the file can't be read or a
     * line is wrong; the parser shouldn't be used then.
     */
    private static boolean readFormatFile(LayoutRecordParser parser, String formatFile, boolean fixed) {
        List<String> lines;
        try {
            // Decoded leniently: a stray non-UTF-8 byte in a comment shouldn't stop the flow.
            lines = new String(Files.readAllBytes(Path.of(formatFile)), StandardCharsets.UTF_8).lines().toList();
        } catch (NoSuchFileException e) {
            // (This used to call System.exit(1), ending the whole JVM.)
            logger.error("Can't find the format file " + formatFile);
            return false;
        } catch (IOException e) {
            logger.error("Can't read the format file " + formatFile + ": " + e);
            return false;
        }

        Set<String> names = new HashSet<>();
        int fieldNum = 0;
        for (int i = 0; i < lines.size(); i++) {
            String line = lines.get(i).strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String where = formatFile + ", line " + (i + 1);
            String[] tokens = line.replace("\"", "").split(",", -1);
            for (int t = 0; t < tokens.length; t++) {
                tokens[t] = tokens[t].trim();
            }
            // Each line must be a field: a line that was skipped used to move
            // every later field of a delimited record onto the next column.
            if (tokens.length != 3 && tokens.length != 5) {
                logger.error(where + ": expected 3 values (name, type, is-key) or 5 (name, type, is-key,"
                        + " start, length), found " + tokens.length);
                return false;
            }
            String name = tokens[0];
            if (name.isEmpty()) {
                logger.error(where + ": the field has no name");
                return false;
            }
            if (!names.add(name) && !name.startsWith("dummy")) {
                logger.warn(where + ": a second field named " + name
                        + "; only the first can be found by name");
            }

            String typeName = tokens[1];
            if (MiscUtil.sqlType(typeName).isEmpty()) {
                // Used to be silent, so a typo such as "intger" went unnoticed.
                logger.warn(where + ", field " + name + ": unknown type \"" + typeName + "\", treated as OTHER");
            }

            String key = tokens[2];
            if (!key.equalsIgnoreCase("true") && !key.equalsIgnoreCase("false")) {
                // "yes", "Y" and "1" used to mean false, silently.
                logger.error(where + ", field " + name + ": is-key must be true or false, not \"" + key + "\"");
                return false;
            }

            int start = -1;
            int length = -1;
            if (tokens.length == 5) {
                try {
                    start = Integer.parseInt(tokens[3]);
                    length = Integer.parseInt(tokens[4]);
                } catch (NumberFormatException e) {
                    logger.error(where + ", field " + name + ": the start and length must be whole numbers, not \""
                            + tokens[3] + "\" and \"" + tokens[4] + "\"");
                    return false;
                }
            }
            if (fixed && (start < 1 || length < 1)) {
                logger.error(where + ", field " + name
                        + ": a fixed-format field needs a start and length of 1 or more"
                        + " (name, type, is-key, start, length)");
                return false;
            }

            FieldSpecification fs = new FieldSpecification(start, length, MiscUtil.getSQLType(typeName));
            fs.setKey(Boolean.parseBoolean(key));
            fs.setName(name);
            fs.setTypeName(typeName);
            fs.setField_num(fieldNum++);
            parser.addField(fs);
        }
        logger.debug("Read " + fieldNum + " fields from " + formatFile);
        return true;
    }

    private static final Logger logger = LogManager.getLogger(ParserFactory.class);
}
