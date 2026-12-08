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
import java.text.SimpleDateFormat;
import java.util.GregorianCalendar;
import java.util.StringTokenizer;

/**
 * The FileRecordWriter outputs the objects that are presented to it to a
 * specified file, either appending to the existing file, or creating a new
 * file.
 *
 * @author Gary Anderson
 */
public class SplitFileWriter extends DestinationWriter {

    public boolean close() {
        boolean retval = false;
        if (initialized && wrtr != null) {
            try {
                for (int i = 0; i < splits; i++) {
                    wrtr[i].flush();
                    wrtr[i].close();
                }
                wrtr = null;
                initialized = false;
                retval = true;
            } catch (IOException e) {
                logger.error(e.toString());
            }
        } else {
            logger.error(AleppoMessages.getString("FileRecordDestination.0")); //$NON-NLS-1$
        }
        return retval;
    }

    public boolean reset() {
        boolean retval = true;
        close();
        for (int i = 0; i < splits; i++) {
            retval = retval && initialize(currentFile[i], append);
        }
        return retval;
    }

    public boolean write(Object record) {

        boolean retval = true;
        try {
            int isplit = 0;
            if (record != null && record.toString().length() > 0) {
                // A record may already be a String (built by a RecordBuilder);
                // only a RecordCapsule can choose its split.
                if (record instanceof RecordCapsule rc && rc.getField("split") != null) {
                    isplit = Integer.parseInt(rc.getField("split").getData().toString());
                }
                if (pmap.containsKey("field") && record instanceof RecordCapsule) {
                    field = (String) pmap.get("field");
                    if (isBinary) {
                        Object o = ((RecordCapsule) record).getField(field).getData();
                        // Class c = o.getClass();
                        if (o instanceof byte[]) {
                            fstream[isplit].write((byte[]) o);
                            fstream[isplit].flush();
                        }
                    } else {
                        wrtr[isplit].write(((RecordCapsule) record).getField(field).getData().toString() + "\n");
                        wrtr[isplit].flush();
                    }
                } else if (pmap.containsKey("fields") && pmap.containsKey("delimiter") && record instanceof RecordCapsule) {
                    StringBuilder foo = new StringBuilder();
                    StringTokenizer stok = new StringTokenizer((String) pmap.get("fields"), (String) pmap.get("delimiter"));
                    while (stok.hasMoreElements()) {
                        String tok = stok.nextToken();
                        if ((((RecordCapsule) record).getField(tok) != null)) {
                            if (((RecordCapsule) record).getField(tok).getData() != null) {
                                foo.append(((RecordCapsule) record).getField(tok).getData().toString() + "|");
                            }
                        } else {
                            foo.append("|");
                        }
                    }
                    wrtr[isplit].write(foo.toString() + "\n");
                    wrtr[isplit].flush();

                } else {
                    logger.debug("Writing: " + record.toString());
                    wrtr[isplit].write(record.toString());
                    wrtr[isplit].flush();
                }
            }
        } catch (IOException e) {
            retval = false;
            logger.error(e.toString());
        }
        return retval;
    }

    /**
     * Allows initialization with a previously opened File.
     *
     * @param file An open file which allows reading.
     * @return true if initialized successfully.
     */
    public boolean initialize(File file, boolean append, int split) {
        boolean retval = false;
        this.append = append;
        if (file != null) {

            try {
                if (pmap.containsKey("isBinary")) {
                    isBinary = Boolean.parseBoolean((String) pmap.get("isBinary"));
                }

                if (isBinary) {
                    fstream[split] = new FileOutputStream(file);
                } else {
                    wrtr[split] = new BufferedWriter(new FileWriter(file, append));
                    currentFile[split] = file.getAbsolutePath();
                    logger.debug(AleppoMessages.getString("FileRecordDestination.5") + currentFile[split] //$NON-NLS-1$
                            + AleppoMessages.getString("FileRecordDestination.6") + append); //$NON-NLS-1$
                }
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
        boolean retval = true;

        URI uri = null;
        File f = null;
        String myfilename = MiscUtil.mapString(props, filename, "%");
        if (myfilename.contains("%TS%")) {
            GregorianCalendar gc = new GregorianCalendar();
            SimpleDateFormat sdf = new SimpleDateFormat();
            sdf.applyPattern("yyyy-MM-dd-HH-mmss");
            String ts = sdf.format(gc.getTime());
            myfilename = myfilename.replace("%TS%", ts);
        } else if (myfilename.contains("%DT")) {
            GregorianCalendar gc = new GregorianCalendar();
            SimpleDateFormat sdf = new SimpleDateFormat();
            sdf.applyPattern("yyyy-MM-dd");
            String ts = sdf.format(gc.getTime());
            myfilename = myfilename.replace("%DT%", ts);
        }
        if (pmap.containsKey("suffix")) {
            suffix = (String) pmap.get("suffix");
        }
        if (pmap.containsKey("splits")) {
            splits = Integer.parseInt((String) pmap.get("splits"));
            System.out.println("Splits: " + splits);
        }
        // Allocate for the default of one split too, not only when a splits
        // parameter is given.
        if (wrtr == null || wrtr.length != splits) {
            wrtr = new BufferedWriter[splits];
            fstream = new FileOutputStream[splits];
            currentFile = new String[splits];
        }

        try {
            for (int i = 0; i < splits; i++) {
                String temp = myfilename + i + suffix;
                if (myfilename.startsWith("file://")) { //$NON-NLS-1$
                    uri = new URI(temp);
                    f = new File(uri);
                } else {
                    f = new File(temp);
                }
                if (f != null) {

                    retval = retval && initialize(f, append, i);
                }
            }
        } catch (URISyntaxException e) {
            logger.error(e.toString());
        }
        initialized = retval;
        return retval;
    }

    protected BufferedWriter[] wrtr = null;
    private FileOutputStream[] fstream = null;
    protected String[] currentFile = null;
    private boolean append = false;
    // private String delimiter = null;
    protected boolean initialized = false;
    private String field = null;
    private boolean isBinary = false;
    protected int splits = 1;
    protected String suffix = "";

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("SplitFileWriter");

    @Override
    public void activate() {
        // TODO Auto-generated method stub

    }

    /** The settings this writer reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("file", "the start of each file's name: file, then the split number, then suffix").file(),
                optional("append", "true to add to existing files instead of replacing them", "false").flag(),
                optional("splits", "how many files to spread records across", "1").count(),
                optional("suffix", "the end of each file's name, such as .txt"),
                optional("field", "write only this field, not the built record"),
                optional("fields", "write these fields, separated by delimiter"),
                optional("delimiter", "the separator in fields, also written between values"),
                optional("isBinary", "true to write the field's bytes as they are", "false").flag())
                .requireOneOf("file", "field");
    }
}
