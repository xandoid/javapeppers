package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.KeySpecification;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import java.io.*;
import java.util.ArrayList;

/**
 * Creates fixed-format and delimited parsers, reading their format files: one
 * line per field, giving its name, type, whether it is a key, and (for fixed
 * format) its start and length.
 */
public class ParserFactory {

    public static RecordParser createParser(int type, Object args) {
        RecordParser retval = null;

        switch (type) {
            case FIXED_FORMAT_PARSER:
                if (args instanceof String) {
                    retval = createFixedFormatParser((String) args);
                }
                break;
            case DELIMITED_PARSER:
                if (args instanceof String[] && ((String[]) args).length == 2) {
                    retval = createDelimiterParser(((String[]) args)[0], ((String[]) args)[1]);
                } else if (args instanceof String) {
                    retval = createDelimiterParser((String) args, null);
                }
                break;
            case XMLNODE_PARSER:
                break;
            default:
                logger.error(AleppoMessages.getString("ParserFactory.0"));
        }
        return retval;
    }


    private static RecordParser createDelimiterParser(String delimiter, String formatfile) {

        logger.debug(AleppoMessages.getString("ParserFactory.1") + delimiter + " " + formatfile);
        DelimiterParser retval = new DelimiterParser(delimiter);

        if (formatfile != null && !addFieldSpecifications(retval, formatfile, false)) {
            return null;
        }
        return retval;
    }

    private static FixedFormatParser createFixedFormatParser(String formatfile) {
        FixedFormatParser retval = new FixedFormatParser();

        if (!addFieldSpecifications(retval, formatfile, true)) {
            return null;
        }

        return retval;
    }

    /**
     * Reads a format file's lines (name, type, is-key[, start, length]) into
     * the parser's field and key specifications. For a fixed-format parser,
     * every line must have a start and length of 1 or more.
     *
     * @return false, with the problem logged, if the file can't be read or a
     * line is wrong; the parser shouldn't be used then.
     */
    private static boolean addFieldSpecifications(KeyedRecordParser p, String formatfile, boolean fixed) {
        boolean retval = true;
        if (formatfile != null) {
            BufferedReader brdr = null;
            ArrayList<String[]> list = new ArrayList<>();

            try {

                logger.debug(AleppoMessages.getString("ParserFactory.3") + formatfile);

                brdr = new BufferedReader(new FileReader(new File(formatfile)));

                // read all of the lines in the file and process
                while (brdr.ready()) {
                    String line = brdr.readLine();
                    if (line != null && line.trim().length() > 0) {
                        logger.debug(line);
                        // remove quotes that are coming from the format file
                        // if any are present.
                        line = line.replace('"', ' ').trim();
                        String[] tokens = line.trim().split(",", -1);
                        if (tokens != null && tokens.length > 2) {
                            list.add(tokens);
                        }
                    }
                }
                logger.debug(AleppoMessages.getString("ParserFactory.5") + list.size()
                        + AleppoMessages.getString("ParserFactory.6"));

                for (int item = 0; item < list.size(); item++) {

                    String[] tokens = list.get(item);
                    // Pull in the basic fields, name, type and isKey
                    String name = tokens[0].trim();
                    String strType = tokens[1].trim();
                    int type = MiscUtil.getSQLType(strType);
                    if (MiscUtil.sqlType(strType).isEmpty()) {
                        // Used to be silent, so a typo such as "intger" went unnoticed.
                        logger.warn(formatfile + ", field " + name + ": unknown type \"" + strType
                                + "\", treated as OTHER");
                    }
                    boolean isKey = Boolean.parseBoolean(tokens[2]);

                    // If there are more tokens, then pull in the
                    // starting position and length for fixed format things.
                    int start = -1;
                    int len = -1;
                    if (tokens.length == 5) {
                        try {
                            start = Integer.parseInt(tokens[3].trim());
                            len = Integer.parseInt(tokens[4].trim());
                        } catch (NumberFormatException e) {
                            logger.error(formatfile + ", field " + name + ": the start and length must be whole numbers, not \""
                                    + tokens[3].trim() + "\" and \"" + tokens[4].trim() + "\"");
                            return false;
                        }
                    }
                    if (fixed && (start < 1 || len < 1)) {
                        // Without this, the parser failed on the first record
                        // (a start and length of -1 made it cut at -2).
                        logger.error(formatfile + ", field " + name
                                + ": a fixed-format field needs a start and length of 1 or more"
                                + " (name, type, is-key, start, length)");
                        return false;
                    }

                    // Build the fields spec and add to the parser
                    FieldSpecification fs = new FieldSpecification(start, len, type);
                    fs.setKey(isKey);
                    fs.setName(name);
                    fs.setTypeName(strType);
                    fs.setField_num(item);

                    p.addField(fs);
                    if (isKey) {
                        KeySpecification ks = new KeySpecification(item, type);
                        p.addKeySpecification(ks);
                    }

                    // Debug message
                    logger.debug(name + ":" + type + ":" + isKey + ":" + start + ":"
                            + len);
                }

            } catch (FileNotFoundException e) {
                // Fail to create the parser. (This used to call System.exit(1),
                // ending the whole JVM.)
                logger.error(AleppoMessages.getString("ParserFactory.11") + " " + formatfile);
                retval = false;
            } catch (IOException e) {
                logger.error(AleppoMessages.getString("ParserFactory.12")
                        + e.toString());
                retval = false;
            } finally {
                if (brdr != null) {
                    try {
                        brdr.close();
                    } catch (IOException e) {
                        logger.warn("Error closing " + formatfile + ": " + e);
                    }
                }
            }

        }
        return retval;
    }

    public static final int FIXED_FORMAT_PARSER = 1;
    public static final int DELIMITED_PARSER = 2;
    public static final int XMLNODE_PARSER = 3;
    public static final int NULL_PARSER = 4;
    public static final int JSON_PARSER = 5;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("ParserFactory");
}
