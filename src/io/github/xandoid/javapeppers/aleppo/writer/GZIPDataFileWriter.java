package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import org.apache.logging.log4j.LogManager;

import java.io.*;
import java.util.zip.GZIPOutputStream;

/**
 * A SplitFileWriter whose files are gzipped.
 */
public class GZIPDataFileWriter extends SplitFileWriter {
    /**
     * Starts writing one split's gzipped file.
     *
     * @param file   The file to write.
     * @param append Ignored: a gzip file is always written new.
     * @param split  Which split the file is for.
     * @return true if the file could be opened.
     */
    public boolean initialize(File file, boolean append, int split) {
        boolean retval = false;

        if (gzs == null) {
            gzs = new GZIPOutputStream[splits];
        }
        if (file != null) {
            logger.debug(AleppoMessages.getString("FileSourceReader.4")
                    + file.getName());

            try {

                gzs[split] = new GZIPOutputStream(new FileOutputStream(file));

                wrtr[split] = new BufferedWriter(new OutputStreamWriter(gzs[split]));
                currentFile[split] = file.getAbsolutePath();
                if (wrtr[split] != null) {
                    retval = true;
                }
                logger.debug(AleppoMessages.getString("FileSourceReader.5"));

            } catch (IOException ioe) {
                openFailed(file, ioe);
                logger.error("Can't open " + file + ": " + getOpenFailure());
            }
        }
        initialized = retval;
        return retval;
    }

    public boolean close() {
        boolean retval = false;
        if (initialized && wrtr != null) {
            try {
                for (int i = 0; i < splits; i++) {
                    gzs[i].finish();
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
            logger.error(AleppoMessages.getString("FileRecordDestination.0"));
        }
        return retval;
    }

    protected GZIPOutputStream gzs[] = null;
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("GZIPDataFileWriter");

}
