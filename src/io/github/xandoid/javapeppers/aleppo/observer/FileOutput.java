/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.observer;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import java.io.*;
import java.net.URI;
import java.net.URISyntaxException;
import java.text.SimpleDateFormat;
import java.util.GregorianCalendar;
import io.github.xandoid.javapeppers.aleppo.common.FlowNode;

/**
 * The FileOutput class outputs the objects that are presented to it to a
 * specified file, either appending to the existing file, or creating a new
 * file.
 *
 * @author Gary Anderson
 */
public class FileOutput extends NullObserver {

    public boolean reset() {
        if (wrtr != null) {
            try {
                wrtr.close();
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
        row_count = 0L;
        return initialize(basefile, append);
    }

    public void flowEvent(FlowNode source, Object event) {
        if (!initialized) {
            initialized = doInitialization();
        }
        if (wrtr == null) {
            return; // no file to write to (setup failed and was logged)
        }
        try {
            logger.debug("Writing: " + event.toString());
            wrtr.write(event.toString().trim() + "\n");
            wrtr.flush();

            row_count = row_count + 1;
            if (row_count == max_rows) {
                rotate();
            }
        } catch (IOException e) {
            logger.error(e.toString());
        }
    }

    public boolean doInitialization() {
        boolean retval = false;
        String file = null;
        if (pmap.containsKey("file")) {
            file = (String) pmap.get("file");
        }
        if (pmap.containsKey("append")) {
            append = Boolean.parseBoolean((String) pmap.get("append"));
        }
        retval = initialize(file, append);
        return retval;
    }

        /**
     * Moves on to the next file once max_rows events have been written. Not in
     * append mode, a file already written in this run is never reopened (which
     * would empty it); a number goes before the extension instead (events.txt,
     * events-1.txt, events-2.txt). In append mode events keep going to the same
     * file. (This used to start the same file over, losing every event so far.)
     */
    private void rotate() {
        try {
            wrtr.close();
        } catch (IOException e) {
            logger.error(e.toString());
        }
        wrtr = null;
        row_count = 0L;
        File next = resolveFile(basefile);
        if (next != null) {
            initialize(append ? next : notYetWritten(next), append);
        }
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

                wrtr = new BufferedWriter(new FileWriter(file, append));
                written.add(file.getAbsoluteFile());
                currentFile = file.getAbsolutePath();
                logger.debug(AleppoMessages.getString("FileRecordDestination.5") + currentFile //$NON-NLS-1$
                        + AleppoMessages.getString("FileRecordDestination.6") + append); //$NON-NLS-1$

                retval = true;
            } catch (IOException ioe) {
                logger.error(ioe.toString());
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
        if (pmap != null && pmap.containsKey("max_rows")) {
            max_rows = Long.parseLong((String) pmap.get("max_rows"));
        }
        if (filename == null || filename.isBlank()) {
            // There is nothing to write to. (A null name used to throw, and a
            // blank one counted as success, so every event then threw.)
            logger.error("FileOutput needs a file to write to");
            return false;
        }
        basefile = filename;
        File f = resolveFile(filename);
        return f != null && initialize(f, append);
    }

    /** Fills in %TS%, %DT% and property tokens and returns the file, or null for a bad file:// URI. */
    private File resolveFile(String filename) {
        String myfilename = filename;
        if (filename.contains("%TS%")) {
            SimpleDateFormat sdf = new SimpleDateFormat("yyyyMMdd_HHmmss");
            myfilename = filename.replace("%TS%", sdf.format(new GregorianCalendar().getTime()));
        } else if (filename.contains("%DT%")) {
            SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd");
            myfilename = filename.replace("%DT%", sdf.format(new GregorianCalendar().getTime()));
        }
        if (props != null) {
            myfilename = MiscUtil.mapString(props, myfilename, "%");
        }
        try {
            return myfilename.startsWith("file://") ? new File(new URI(myfilename)) : new File(myfilename); //$NON-NLS-1$
        } catch (URISyntaxException | IllegalArgumentException e) {
            logger.error(e.toString());
            return null;
        }
    }

    protected BufferedWriter wrtr = null;
    protected String currentFile = null;
    private boolean append = false;
    // private String delimiter = null;
    private boolean initialized = false;

    private String basefile = null;
    private long max_rows = Long.MAX_VALUE;
    private long row_count = 0L;
    /** The files written in this run, so rotation never reopens (and empties) one. */
    private final java.util.Set<File> written = new java.util.HashSet<>();

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("FileOutput");

    /** The settings this observer reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("file", "the file to write events to").file(),
                optional("append", "true to add to an existing file instead of replacing it", "false").flag(),
                optional("max_rows", "move on to a numbered file (events-1.txt, ...) after this many lines; with append, keep one file").count());
    }
}
