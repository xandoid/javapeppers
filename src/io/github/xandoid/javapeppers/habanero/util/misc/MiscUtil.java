package io.github.xandoid.javapeppers.habanero.util.misc;

import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretException;
import io.github.xandoid.javapeppers.habanero.HabaneroMessages;
import org.apache.commons.codec.DecoderException;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.codec.binary.Hex;
import org.apache.logging.log4j.LogManager;

import javax.xml.transform.stream.StreamSource;
import java.io.*;
import java.net.URL;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.SimpleDateFormat;
import java.util.*;

/**
 * Assorted helpers: loading XML properties files and files from the
 * classpath, console input, SQL type names, filling in %name% tokens from
 * properties, hex and base64 encoding, and masking credentials in logs.
 */
public class MiscUtil {

    /**
     * Returns the value, or a mask if the key looks like it holds a credential
     * (pwd, password, secret, token). Use when logging property values.
     */
    public static String maskIfSensitive(String key, String value) {
        if (key == null || value == null) {
            return value;
        }
        String k = key.toLowerCase(Locale.ROOT);
        boolean sensitive = k.contains("pwd") || k.contains("password") || k.contains("secret") || k.contains("token");
        return sensitive ? "********" : value;
    }

    private static Base64 urlSafeCodec = new Base64(true);
    private static Base64 secondCodec = new Base64(false);
    private static Hex hexCodec = new Hex();

    private static HashMap<Character, Character> map = new HashMap<>();
    private static MessageDigest mMessageDigest = null;

    /**
     * Returns the name of an object's class without its package.
     *
     * @param c The object.
     * @return The name of the class without the package name.
     */
    public static String getBaseClassName(Object c) {
        String retval = null;
        if (c != null) {
            String name = c.getClass().getSimpleName();
            int idx = name.lastIndexOf('.');
            if (idx > 0) {
                retval = name.substring(idx + 1);
            } else {
                retval = name;
            }
        } else {
            logger.error(HabaneroMessages.getString("MiscUtil.0"));
        }
        return retval;
    }

    /**
     * This method is just intended to bring a single line input in from the
     * console. Actually it is really more general purpose than that since you
     * provide the input stream, although it is really intended for simple
     * single line of input, so beware if you pass in a response file since it
     * will only read a single line from the file.
     *
     * @param in     The input stream to read from. If this is null, then System.in
     *               will be assumed.
     * @param prompt The prompt string to pass to the user if the input stream is
     *               the console or null (in which case the console is assumed).
     */
    public static String getConsoleInput(InputStream in, String prompt) {
        String ret = "";
        InputStream in_local = in;
        try {
            // Output a prompt if we are using the default console input
            if (in_local == null || in_local == System.in) {
                System.out.print(prompt);
                in_local = System.in;
            }
            BufferedReader rdr = new BufferedReader(new InputStreamReader(in_local));
            if (rdr != null) {
                while (ret != null && ret.length() == 0) {
                    ret = rdr.readLine();
                }

            }
        } catch (IOException ioe) {
            logger.error(ioe.toString());
        }
        return ret;
    }

    /**
     * This method is just intended to bring a single line input in from the
     * console. Unlike the getConsoleInput method, this method obscures the
     * input by echoing asterisk symbols to the screen. Actually it is really
     * more general purpose than that since you provide the input stream,
     * although it is really intended for simple single line of input, so beware
     * if you pass in a response file since it will only read a single line from
     * the file.
     */
    public static String getConsoleInputMasked(InputStream in, String prompt) {

        String ret = "";

        // Request the user to supply a password string
        try {
            char[] p = PasswordField.getPassword(new PushbackInputStream(System.in), prompt);
            if (p != null) {
                ret = String.valueOf(p);
            }
        } catch (IOException ioe) {
            logger.error(ioe.toString());
        }
        return ret;
    }

    /**
     * Loads an XML properties file from the classpath. ${provider:...} secret
     * references in its values are filled in.
     *
     * @param f The name of the properties file, on the classpath.
     * @return the properties, or null if the file can't be loaded.
     */
    public static Properties loadXMLPropertiesFile(String f) {

        Properties ret = null;
        try {
            String filename = new File("./", f).toString();

            StreamSource source = new StreamSource(ClassLoader.getSystemResourceAsStream(filename));
            if (source != null && (source.getInputStream() != null)) {
                ret = new Properties();
                ret.loadFromXML(source.getInputStream());
                // ${env:...}, ${file:...} and other secret references.
                try {
                    ret = SecretResolver.resolveProperties(ret);
                } catch (SecretException e) {
                    logger.error(filename + ": " + e.getMessage());
                    return null;
                }
            } else {
                logger.error(HabaneroMessages.getString("MiscUtil.4") +
                        filename);
            }
            return ret;
        } catch (IOException ioe) {
            logger.error(ioe.toString());
            ret = null;
        }

        return ret;
    }

    /**
     * Requests input for the value of a user id. If the input stream is null
     * then the console (System.in) will be assumed.
     *
     * @param in     The input stream to use for prompting. If this is null, then
     *               System.in will be used (typically console).
     * @param prompt The string to use for prompting the user. You can set this to
     *               null if you are reading from a stream that does not need a
     *               prompt.
     * @return the user id that was entered.
     */
    public static String getUID(InputStream in, String prompt) {
        String retval = null;
        if (in == null) {
            retval = getConsoleInput(System.in, prompt);
        } else {
            retval = getConsoleInput(in, prompt);
        }
        return retval;
    }

    /**
     * Requests input for the value of a password. If the input stream is the
     * console, then the keyboard input will be masked for security reasons.
     *
     * @param in     The input stream to use for prompting. If this is null, then
     *               System.in will be used (typically console).
     * @param prompt The string to use for prompting the user. You can set this to
     *               null if you are reading from a stream that does not need a
     *               prompt.
     * @return Returns the string representation of the password.
     */
    public static String getPWD(InputStream in, String prompt) {
        String retval = null;
        if (in == null || in == System.in) {
            retval = getConsoleInputMasked(in, prompt);
        } else {
            retval = getConsoleInput(in, prompt);
        }
        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("MiscUtil");

    /**
     * Reads a file into a string. As each line is read, it is trimmed and then
     * a single blank space is added to the end of the line. The file will be
     * searched for in the classpath so you need only provide a name relative to
     * some directory that has been specified in the classpath.
     *
     * @param filename The file to read.
     * @return A single string with the concatenated contents of the specified
     * file.
     */
    public static String fileToString(String filename) {

        String ret = null;
        try {
            URL foo = ClassLoader.getSystemResource(filename);
            if (foo != null) {

                try (java.io.InputStream sqlcfg = foo.openStream()) {
                    try (BufferedReader sqlrdr = new BufferedReader(new java.io.InputStreamReader(sqlcfg))) {
                        StringBuilder querysb = new StringBuilder();
                        while (sqlrdr.ready()) {
                            String temp = sqlrdr.readLine();
                            if (temp != null) {
                                querysb.append(temp.trim() + " ");
                            }
                        }
                        ret = querysb.toString();
                        sqlrdr.close();
                    }
                }
            } else {
                logger.error("Unable to load file:" + filename);
            }

        } catch (IOException ioe) {
            logger.error(ioe.toString());
        } catch (NullPointerException npe) {
            logger.error(HabaneroMessages.getString("MiscUtil.6") + filename);
        }

        return ret;
    }

    /**
     * Reads a file from the classpath into a list of its lines, each trimmed.
     *
     * @param filename The file to read.
     * @param size     The list's initial capacity.
     * @return the lines, or null if the file can't be read.
     */
    public static ArrayList<String> fileToArrayList(String filename, int size) {

        ArrayList<String> ret = null;
        try (java.io.InputStream sqlcfg = ClassLoader.getSystemResource(filename).openStream()) {
            try (BufferedReader sqlrdr = new BufferedReader(new java.io.InputStreamReader(sqlcfg))) {
                ret = new ArrayList<>(size);
                while (sqlrdr.ready()) {
                    String temp = sqlrdr.readLine();
                    if (temp != null) {
                        ret.add(temp.trim());
                    }
                }
                sqlrdr.close();
            }

        } catch (IOException ioe) {
            logger.error(ioe.toString());
        } catch (NullPointerException npe) {
            logger.error(HabaneroMessages.getString("MiscUtil.7") + filename);
        }

        return ret;
    }

    /**
     * Returns the java.sql.Types value for a type name such as varchar,
     * integer or timestamp, or {@link java.sql.Types#OTHER} if the name isn't
     * recognized (see {@link #sqlType(String)}, which says which).
     *
     * @param s The type name, in any case.
     * @return A java.sql.Types value such as java.sql.Types.CHAR.
     */
    public static int getSQLType(String s) {
        return sqlType(s).orElse(java.sql.Types.OTHER);
    }

    /**
     * Returns the java.sql.Types value for a type name, or nothing if the
     * name isn't recognized. Recognized, in any case and with spaces or
     * underscores between words:
     * <ul>
     * <li>every {@link java.sql.JDBCType} name (bigint, blob, numeric,
     * timestamp with timezone, ...);</li>
     * <li>these names, mapped as they always have been: char, varchar and
     * character as CHAR; int, smallint and integer as INTEGER;</li>
     * <li>common database names: varchar2 and nvarchar2 as CHAR, number as
     * NUMERIC, datetime as TIMESTAMP;</li>
     * <li>a whole number, taken as a type code as it is, since drivers report
     * codes of their own that java.sql.Types doesn't list.</li>
     * </ul>
     *
     * @param s The type name.
     * @return The type, or empty if s is null, blank or not recognized.
     */
    public static OptionalInt sqlType(String s) {
        if (s == null || s.isBlank()) {
            return OptionalInt.empty();
        }
        String name = s.trim().toUpperCase(Locale.ROOT).replaceAll("[\\s_]+", "_");
        Integer alias = SQL_TYPE_ALIASES.get(name);
        if (alias != null) {
            return OptionalInt.of(alias);
        }
        if (name.matches("-?\\d+")) {
            try {
                return OptionalInt.of(Integer.parseInt(name));
            } catch (NumberFormatException e) {
                return OptionalInt.empty();
            }
        }
        for (java.sql.JDBCType t : java.sql.JDBCType.values()) {
            if (t.getName().equals(name) || t.getName().equals(name.replace("_", ""))) {
                return OptionalInt.of(t.getVendorTypeNumber());
            }
        }
        return OptionalInt.empty();
    }

    /** Type names that aren't JDBCType names, or that map differently. */
    private static final Map<String, Integer> SQL_TYPE_ALIASES = Map.of(
            "CHAR", java.sql.Types.CHAR,
            "VARCHAR", java.sql.Types.CHAR,
            "CHARACTER", java.sql.Types.CHAR,
            "VARCHAR2", java.sql.Types.CHAR,
            "NVARCHAR2", java.sql.Types.CHAR,
            "INT", java.sql.Types.INTEGER,
            "SMALLINT", java.sql.Types.INTEGER,
            "NUMBER", java.sql.Types.NUMERIC,
            "DATETIME", java.sql.Types.TIMESTAMP);

    /**
     * Decodes a string encoded by encodeB64String: base64, twice (the first pass
     * standard, the second URL-safe). Used for 1.x "encrypted" passwords.
     *
     * @param input The input string.
     * @return The decoded string.
     */
    public static synchronized String decodeB64String(String input) {
        String retval = null;
        try {
            retval = new String(secondCodec.decode(input.getBytes()));
            retval = new String(urlSafeCodec.decode(retval.getBytes()), "UTF-8");
        } catch (UnsupportedEncodingException e) {
            e.printStackTrace();
        }
        return retval;
    }

    public static String decodeSimpleB64String(String input) {
        String retval = null;
        try {
            // Decode (this used to call encode).
            retval = new String(urlSafeCodec.decode(input.getBytes()), "UTF-8");
        } catch (UnsupportedEncodingException e) {
            e.printStackTrace();
        }
        return retval;
    }

    /**
     * Encodes a string with base64 twice (the first pass URL-safe, the second
     * standard), as 1.x "encrypted" passwords were. This is encoding, not
     * encryption.
     *
     * @param input The input string.
     * @return The encoded string.
     */
    public static String encodeB64String(String input) {
        String retval = null;
        try {
            retval = new String(urlSafeCodec.encode(input.getBytes()), "UTF-8");
            retval = new String(secondCodec.encode(retval.getBytes()));
        } catch (UnsupportedEncodingException e) {
            e.printStackTrace();
        }
        return retval;
    }

    public static byte[] encodeHexBytes(byte[] input) {
        byte[] retval = null;
        retval = hexCodec.encode(input);
        return retval;
    }

    public static byte[] decodeHexBytes(byte[] input) {
        byte[] retval = null;
        try {
            retval = hexCodec.decode(input);
        } catch (DecoderException e) {
            e.printStackTrace();
        }
        return retval;
    }

    /**
     * Replaces every occurrence of a token in a string, allowing for nulls.
     *
     * @param input The string to change.
     * @param token The substring to look for.
     * @param value The replacement value.
     * @return The converted String.
     */
    public static String replaceToken(String input, String token, String value) {
        if (input == null || token == null || value == null) {
            return input;
        }
        // Literal replacement: replaceAll treated the token as a regular
        // expression and the value as a replacement pattern ($5 threw).
        return input.replace(token, value);
    }

    public static ArrayList<String> StringToList(String input, String delim) {
        // An empty list (not null) when there are no values: callers use the
        // result directly.
        ArrayList<String> retval = new ArrayList<>();
        StringTokenizer stok = new StringTokenizer(input, delim);
        while (stok.hasMoreTokens()) {
            retval.add(stok.nextToken().trim());
        }
        return retval;
    }

    /**
     * Replaces the tokens in a string, marked at both ends by a delimiter (such as
     * %name%), with the values of the properties of those names. A token that
     * isn't a property, and a stray delimiter, are kept as they are.
     *
     * @param p     The properties whose names may appear as tokens.
     * @param in    The input string.
     * @param delim The delimiter that marks a token.
     * @return the string, with the tokens replaced.
     */
    public static String mapString(Properties p, String in, String delim) {
        // special case for db select statements
        if (in.toUpperCase().trim().startsWith("SELECT")) {
            return in;
        }
        // Replace only delim+key+delim where key is a property. Everything else
        // stays as written: a stray delimiter is kept, and so is an unknown
        // token. (This used to split on the delimiter and drop every one of
        // them, and replaced any text between delimiters that matched a key.)
        StringBuilder out = new StringBuilder();
        int dl = delim.length();
        int i = 0;
        while (i < in.length()) {
            int start = in.indexOf(delim, i);
            int end = start < 0 ? -1 : in.indexOf(delim, start + dl);
            if (end < 0) {
                out.append(in, i, in.length());
                break;
            }
            String key = in.substring(start + dl, end);
            if (p != null && !key.isEmpty() && p.containsKey(key)) {
                out.append(in, i, start).append(p.getProperty(key));
                i = end + dl;
            } else {
                // Not a token: keep the first delimiter and look again from the
                // second, which may start a real token.
                out.append(in, i, start + dl);
                i = start + dl;
            }
        }
        return out.toString();
    }

    public static String buildPathFromHash(String hash, String os) {
        String retval = null;
        // Length of characters to process
        int l = 5;

        if (map.isEmpty()) {
            map.put('A', 'A');
            map.put('B', 'B');
            map.put('C', 'C');
            map.put('D', 'D');
            map.put('E', 'E');
            map.put('F', 'F');
            map.put('G', 'G');
            map.put('H', 'H');
            map.put('I', 'I');
            map.put('J', 'A');
            map.put('K', 'B');
            map.put('L', 'C');
            map.put('M', 'D');
            map.put('N', 'E');
            map.put('O', 'F');
            map.put('P', 'G');
            map.put('Q', 'H');
            map.put('R', 'I');
            map.put('S', 'A');
            map.put('T', 'B');
            map.put('U', 'C');
            map.put('V', 'D');
            map.put('W', 'E');
            map.put('X', 'F');
            map.put('Y', 'G');
            map.put('Z', 'H');
            map.put('0', 'I');
            map.put('1', 'A');
            map.put('2', 'B');
            map.put('3', 'C');
            map.put('4', 'D');
            map.put('5', 'E');
            map.put('6', 'F');
            map.put('7', 'G');
            map.put('8', 'H');
            map.put('9', 'I');
            map.put(',', 'A');
            map.put('+', 'B');
            map.put('/', 'C');

        }

        // Get the first 'l' characters in uppercase - skip the first
        // character since that will be the routing letter for
        // initial partitioning.
        String temp = hash.toUpperCase().substring(1, l + 1);

        char[] chars = new char[l * 3];
        int level = 0;
        char[] suffix = {'1', '2', '3', '4', '5'};
        for (int i = 0; i < l * 3; i = i + 3) {
            chars[i] = temp.charAt(level);
            if (map.containsKey(chars[i])) {
                chars[i] = map.get(chars[i]);
            } else {
                chars[i] = chars[i];
            }
            chars[i + 1] = suffix[level];
            if (os.equals("linux")) {
                chars[i + 2] = '/';
            } else {
                chars[i + 2] = '\\';
            }
            level++;
        }

        retval = String.copyValueOf(chars).trim() + hash.trim();
        return retval;
    }

    private static MessageDigest getMessageDigest() {
        MessageDigest retval = null;

        try {
            if (mMessageDigest == null) {
                retval = MessageDigest.getInstance("SHA-256");
            } else {
                retval = mMessageDigest;
            }
        } catch (NoSuchAlgorithmException e) {
            e.printStackTrace();
        }
        return retval;
    }

    public static String hashIMEI(String imei) {

        String retval = null;
        MessageDigest md = getMessageDigest();
        md.update(imei.getBytes());
        byte[] digest = md.digest();

        Hex h = new Hex();
        retval = new String(h.encode(digest));
        return retval;
    }

    public static boolean isCheckDigitValid(String imei, int cdigit) {

        boolean retval = false;

        if (cdigit == calcLuhnCheckDigit(imei)) {
            retval = true;
        }
        return retval;
    }

    public static boolean validateIMEI(String imei) {
        boolean retval = false;
        try {
            if (imei.length() == 15) {
                retval = MiscUtil.isCheckDigitValid(imei.substring(0, 14), Integer.parseInt(imei.substring(14)));
            }
        } catch (Exception e) {
            System.err.println(imei);
        }

        return retval;
    }

    /**
     * This method calculates the proper check digit for an IMEI number
     * expressed as a 14 digit numeric string (not HEX).
     * <p>
     * The Luhn algorithm is used to calculate the check digit as follows:
     * <p>
     * 1) Starting at the rightmost digit, double that digit and if it is 10 or
     * greater, then add the individual digits to our checksum. (for example 7*2
     * =14 then you would add 1+4 to the running total. 2) For the next digit,
     * just add to the checksum. 3) Alternate between doubling the digit and not
     * doubling the digit before adding to the running total. 4) When you have
     * processed all digits, then multiply by 9 and take the modulus 10 of that
     * number ( for example: if checksum was 62 then 62*9= 558 so the check
     * digit would be 558 modulo 10 which would be 8.
     *
     * @param imei - A 14 characters string consisting of numeric digits (0-9).
     * @return The proper check digit according to the Luhn algorithm.
     */
    public static int calcLuhnCheckDigit(String imei) {
        int retval = -1;

        char[] foo = imei.toCharArray();

        int sum = 0;
        boolean dbldigit = true;
        try {
            for (int i = foo.length - 1; i >= 0; i--) {
                if (dbldigit) {
                    int n = Integer.parseInt(String.valueOf(foo[i]));
                    n = n * 2;
                    if (n > 9) {
                        char[] bar = Integer.valueOf(n).toString().toCharArray();
                        sum += Integer.parseInt(String.valueOf(bar[0]));
                        sum += Integer.parseInt(String.valueOf(bar[1]));
                    } else {
                        sum += n;
                    }
                } else {
                    sum += Integer.parseInt(String.valueOf(foo[i]));
                }
                dbldigit = !dbldigit;
            }
            sum = sum * 9;
            retval = sum % 10;
        } catch (Exception e) {
            System.out.println(imei);
        }
        return retval;
    }

    public static String getCurrentDateString() {
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
        return sdf.format(new GregorianCalendar().getTime());
    }

    public static String getOffsetDateString(int days) {
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
        long foo = new GregorianCalendar().getTimeInMillis() + (days * 24L * 60L * 60L * 1000L);
        GregorianCalendar bar = new GregorianCalendar();
        bar.setTimeInMillis(foo);
        return sdf.format(bar.getTime());
    }

    public static String getCurrentTimeString() {
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        return sdf.format(new GregorianCalendar().getTime());
    }
}
