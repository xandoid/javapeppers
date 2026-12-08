/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.writer;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import java.io.*;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.text.SimpleDateFormat;
import java.util.EnumSet;
import java.util.GregorianCalendar;
import java.util.HashSet;
import java.util.Set;
import java.util.StringTokenizer;

/**
 * The FileRecordWriter outputs the objects that are presented to it to a
 * specified file, either appending to the existing file, or creating a new
 * file.
 * <p>
 * Text records are trimmed and written one per line. Set the parameter
 * trim="false" to write them exactly instead (needed for CRLF line endings,
 * or for tab-delimited lines whose first or last fields can be empty).
 *
 * @author Gary Anderson
 */
public class FileRecordWriter extends DestinationWriter {

    public boolean close() {
        boolean retval = false;
        if (initialized && wrtr != null) {
            try {
                wrtr.flush();
                wrtr.close();
                wrtr = null;
                initialized = false;
                retval = true;
            } catch (IOException e) {
                logger.error(e.toString());
            }
        } else {
            if (currentFile != null && currentFile.trim().length() > 0) {
                logger.error(currentFile + ":" + AleppoMessages.getString("FileRecordDestination.0")); //$NON-NLS-1$
            }
        }
        return retval;
    }

    public boolean reset() {
        close();
        row_count = 0L;
        return initialize(basefile, append);
    }

    public boolean write(Object record) {

        boolean retval = true;
        try {
            if (record != null && record.toString().length() > 0) {
                if (pmap.containsKey("field") && record instanceof RecordCapsule) {
                    String pfx = "";
                    String path = "";
                    if (pmap.containsKey("file_pfx")) {
                        pfx = (String) pmap.get("file_pfx");
                    }
                    if (pmap.containsKey("path")) {
                        path = (String) pmap.get("path");
                    }
                    if (((RecordCapsule) record).checkField(pfx + "output_file_name")) {
                        close();
                        initialized = initialize(path + ((RecordCapsule) record).getField(pfx + "output_file_name").getData().toString(), append);
                    }
                    field = (String) pmap.get("field");

                    if (isBinary) {
                        Object o = ((RecordCapsule) record).getField(field).getData();
                        // Class c = o.getClass();
                        if (o instanceof byte[]) {
                            fstream.write((byte[]) o);
                            fstream.flush();
                        }
                    } else {
                        if (pmap.containsKey("field_delim")) {
                            String delim = (String) pmap.get("field_delim");
                            StringTokenizer stok = new StringTokenizer(field, delim);
                            String fdelim = "";
                            while (stok.hasMoreElements()) {
                                String tok = stok.nextToken();
                                if (((RecordCapsule) record).getField(tok) == null || ((RecordCapsule) record).getField(tok).isNull()) {
                                    // A missing or null field is an empty value.
                                    wrtr.write(fdelim);
                                } else {
                                    String value = ((RecordCapsule) record).getField(tok).getData().toString();
                                    wrtr.write(fdelim + (trim ? value.trim() : value));
                                }
                                fdelim = delim;
                            }
                            wrtr.write("\n");
                        } else {
                            String ts = "";
                            if (doTS) {
                                GregorianCalendar gc = new GregorianCalendar();
                                SimpleDateFormat sdf = new SimpleDateFormat();
                                sdf.applyPattern("yyyyMMdd_HHmmss");
                                ts = sdf.format(gc.getTime()) + "|";
                            }
                            if (((RecordCapsule) record).getField(field) != null && !((RecordCapsule) record).getField(field).isNull()) {
                                wrtr.write(ts + ((RecordCapsule) record).getField(field).getData().toString() + "\n");

                            }
                        }

                        wrtr.flush();
                    }
                } else {
                    logger.debug("Writing: " + record.toString());
                    if (trim) {
                        wrtr.write(record.toString().trim() + "\n");
                    } else {
                        // As given, ending with one line ending: a record that already
                        // ends with \n (or \r\n) gets nothing added.
                        String text = record.toString();
                        wrtr.write(text.endsWith("\n") ? text : text + "\n");
                    }
                    wrtr.flush();
                }
                row_count = row_count + 1;
                if (row_count == max_rows) {
                    rotate();
                }
            }
        } catch (IOException e) {
            retval = false;
            logger.error(e.toString());
        }
        return retval;
    }

    /**
     * Applies the "chmod" parameter to the output file. Numeric modes (644, 0755)
     * and rwx strings (rw-r--r--) are applied directly; anything else, such as
     * symbolic (u+x) or setuid/sticky (4755) modes, is passed to the chmod
     * command as a separate argument, without a shell. Failures are logged but
     * do not fail initialization.
     */
    private void applyPermissions(Path path, String mode) {
        try {
            Set<PosixFilePermission> perms = null;
            if (mode.matches("0?[0-7]{3}")) {
                perms = fromOctal(Integer.parseInt(mode, 8));
            } else if (mode.matches("[r-][w-][x-][r-][w-][x-][r-][w-][x-]")) {
                perms = PosixFilePermissions.fromString(mode);
            }

            if (perms != null) {
                Files.setPosixFilePermissions(path, perms);
            } else {
                Process p = new ProcessBuilder("chmod", mode, path.toString())
                        .redirectErrorStream(true).start();
                String output = new String(p.getInputStream().readAllBytes()).trim();
                int rc = p.waitFor();
                if (rc != 0) {
                    logger.error("chmod {} {} failed (exit {}): {}", mode, path, rc, output);
                }
            }
        } catch (UnsupportedOperationException e) {
            logger.warn("chmod ignored: file system does not support POSIX permissions for {}", path);
        } catch (IOException e) {
            logger.error("chmod {} {} failed: {}", mode, path, e.toString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("chmod {} {} interrupted", mode, path);
        }
    }

    private static Set<PosixFilePermission> fromOctal(int mode) {
        PosixFilePermission[] bits = {
                PosixFilePermission.OTHERS_EXECUTE, PosixFilePermission.OTHERS_WRITE, PosixFilePermission.OTHERS_READ,
                PosixFilePermission.GROUP_EXECUTE, PosixFilePermission.GROUP_WRITE, PosixFilePermission.GROUP_READ,
                PosixFilePermission.OWNER_EXECUTE, PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_READ};
        Set<PosixFilePermission> perms = EnumSet.noneOf(PosixFilePermission.class);
        for (int i = 0; i < bits.length; i++) {
            if ((mode & (1 << i)) != 0) {
                perms.add(bits[i]);
            }
        }
        return perms;
    }

    /**
     * Allows initialization with a previously opened File.
     *
     * @param file An open file which allows reading.
     * @return true if initialized successfully.
     */
    public boolean initialize(File file, boolean append) {
        boolean retval = false;
        this.append = append;
        if (file != null) {

            try {
                if (pmap.containsKey("isBinary")) {
                    isBinary = Boolean.parseBoolean((String) pmap.get("isBinary"));
                }


                if (isBinary) {
                    fstream = new FileOutputStream(file);
                } else {
                    // doTS="false" used to turn timestamps on: any value did.
                    if (pmap.containsKey("doTS")) {
                        doTS = Boolean.parseBoolean(pmap.get("doTS").toString().trim());
                    }
                    wrtr = new BufferedWriter(new FileWriter(file, append));
                    currentFile = file.getAbsolutePath();
                    if (pmap.containsKey("chmod")) {
                        applyPermissions(file.toPath(), pmap.get("chmod").toString().trim());
                    }

                    logger.debug(AleppoMessages.getString("FileRecordDestination.5") + currentFile //$NON-NLS-1$
                            + AleppoMessages.getString("FileRecordDestination.6") + append); //$NON-NLS-1$
                }
                written.add(file.getAbsoluteFile());
                retval = true;
            } catch (IOException ioe) {
                openFailed(file, ioe);
                logger.error("Can't open " + file + ": " + getOpenFailure());
            }
        }
        initialized = retval;
        return retval;
    }

    /**
     * Initializes this record destination with the specified file.
     * <p>
     * <br>
     * <br>
     * Note: if the filename contains the following tokens they will be
     * substituted with values:
     * <ul>
     * <li>%TS% - The token will be replaced by a timestamp of the form
     * yyyy-MM-dd-HH-mmss</li>
     * <li>%DT% - The token will be replaced with a date yyyy-mm-dd</li>
     * </ul>
     *
     * @param filename The name of the file to write.
     * @param append   If true, then then if there is an existing file, the new
     *                 contents will be appended to it, otherwise the file will be
     *                 overwritten.
     * @return true If the file can be opened and initialized as a record
     * source.
     */
    public boolean initialize(String filename, boolean append) {
        boolean retval = false;
        basefile = new String(filename);
        if (pmap.containsKey("max_rows")) {
            max_rows = Long.parseLong((String) pmap.get("max_rows"));
        }
        if (pmap.containsKey("trim")) {
            trim = Boolean.parseBoolean(pmap.get("trim").toString().trim());
        }

        if (filename != null && filename.trim().length() > 0) {
            File f = resolveFile(filename);
            if (f != null) {
                retval = initialize(f, append);
            }
        } else {
            retval = true;
        }
        return retval;
    }

    /**
     * Starts the next file once max_rows rows have been written. The name's
     * tokens (%TS%, %DT%, properties) are filled in again, but a file this
     * writer has already written during the run is never reopened for
     * writing: a number goes before the extension instead (out.txt, out-1.txt,
     * out-2.txt). This used to call reset(), which truncated the same file
     * and lost every row written so far. In append mode rows keep being
     * appended to the same file, which loses nothing.
     */
    private boolean rotate() {
        close();
        row_count = 0L;
        File next = resolveFile(basefile);
        if (next == null) {
            return false;
        }
        if (!append) {
            next = notYetWritten(next);
        }
        return initialize(next, append);
    }

    /** {@code f}, or the first of f-1, f-2, ... (before the extension) not written in this run. */
    private File notYetWritten(File f) {
        if (!written.contains(f.getAbsoluteFile())) {
            return f;
        }
        String name = f.getName();
        int dot = name.lastIndexOf('.');
        String stem = dot > 0 ? name.substring(0, dot) : name;
        String ext = dot > 0 ? name.substring(dot) : "";
        for (int n = 1; ; n++) {
            File candidate = new File(f.getParentFile(), stem + "-" + n + ext);
            if (!written.contains(candidate.getAbsoluteFile())) {
                return candidate;
            }
        }
    }

    /** Fills in %TS%, %DT% and property tokens and returns the file, or null for a bad file:// URI. */
    private File resolveFile(String filename) {
        String myfilename = filename;
        if (filename.contains("%TS%")) {
            GregorianCalendar gc = new GregorianCalendar();
            SimpleDateFormat sdf = new SimpleDateFormat();
            sdf.applyPattern("yyyyMMdd_HHmmss");
            String ts = sdf.format(gc.getTime());
            myfilename = filename.replace("%TS%", ts);
        } else if (filename.contains("%DT%")) {
            GregorianCalendar gc = new GregorianCalendar();
            SimpleDateFormat sdf = new SimpleDateFormat();
            sdf.applyPattern("yyyy-MM-dd");
            String ts = sdf.format(gc.getTime());
            myfilename = filename.replace("%DT%", ts);
        }

        myfilename = MiscUtil.mapString(props, myfilename, "%");
        try {
            if (myfilename.startsWith("file://")) { //$NON-NLS-1$
                return new File(new URI(myfilename));
            }
            return new File(myfilename);
        } catch (URISyntaxException e) {
            logger.error(e.toString());
            return null;
        }
    }

    protected BufferedWriter wrtr = null;
    private FileOutputStream fstream = null;
    protected String currentFile = null;
    private boolean append = false;
    // private String delimiter = null;
    private boolean initialized = false;
    private String field = null;
    private boolean isBinary = false;
    private String basefile = null;
    /** Files opened for writing during this run, so rotation never truncates one. */
    private final Set<File> written = new HashSet<>();
    private long max_rows = Long.MAX_VALUE;
    private long row_count = 0L;
    private boolean doTS = false;
    /**
     * The "trim" parameter: true (the default) trims each text record, and each
     * field value in field_delim mode, before writing it; false writes them
     * exactly, keeping edge whitespace, empty edge fields of tab-delimited
     * lines and CRLF line endings.
     */
    private boolean trim = true;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("FileRecordWriter");

    @Override
    public void activate() {
        // TODO Auto-generated method stub

    }

    /** The settings this writer reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("file", "the file to write; %TS%, %DT% and %property% are filled in").file(),
                optional("append", "true to add to an existing file instead of replacing it", "false").flag(),
                optional("field", "write only these fields (separated by field_delim), not the built record"),
                optional("field_delim", "the separator between the names in field, also written between values"),
                optional("file_pfx", "the prefix of the output_file_name field that switches files"),
                optional("path", "the folder for files named by records").folder(),
                optional("isBinary", "true to write the field's bytes as they are", "false").flag(),
                optional("doTS", "true to start each value with a timestamp", "false").flag(),
                optional("chmod", "permissions for the file, such as 640 or rw-r-----"),
                optional("max_rows", "start a new numbered file after this many rows").count(),
                optional("trim", "false to write records exactly as built", "true").flag())
                .requireOneOf("file", "field");
    }
}
