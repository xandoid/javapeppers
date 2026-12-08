package io.github.xandoid.javapeppers.habanero.util.loader;

import org.apache.logging.log4j.LogManager;

import java.io.*;

/**
 * Reads a file one record (line) at a time, keeping the current record and a
 * count.
 */
public class RecordFile {

    public RecordFile() {
    }

    public RecordFile(String filename) {
        this.filename = filename;
        initialize(filename);
    }

    /**
     * Opens the specified file and reads its first record, ready for processing.
     *
     * @param filename The file to read.
     */
    protected void initialize(String filename) {
        this.filename = filename;
        try {
            rdr = new BufferedReader(new FileReader(new File(filename)));
            if (rdr.ready()) {
                eof = false;
                readNextLine();
            }
        } catch (IOException ioe) {
            // Treat an unreadable file (missing, a directory, no permission) as
            // having no records. This used to call System.exit(1), ending the
            // whole JVM.
            logger.error("Unable to read record file " + filename + ": " + ioe);
            eof = true;
            current = null;
            if (rdr != null) {
                try {
                    rdr.close();
                } catch (IOException e) {
                    logger.warn("Error closing " + filename + ": " + e);
                }
                rdr = null;
            }
        }
    }

    /**
     * Checks to see if the file has been fully read.
     *
     * @return true if the file is past end of file, otherwise false.
     */
    public boolean isEOF() {
        return eof;
    }

    /**
     * Returns the record most recently read.
     *
     * @return The next record not yet processed.
     */
    public String getCurrentRecord() {
        String ret = null;
        if (current != null) {
            ret = current;
            readNextLine();
        }
        return ret;
    }

    /**
     * Returns the part of the record that is its key. Subclasses override it; by
     * default the whole record is the key.
     *
     * @return the key.
     */
    public String getRecordKey() {
        return current;
    }

    public String getFilename() {
        return filename;
    }

    public long getCount() {
        return reccount;
    }

    private void readNextLine() {
        try {
            if (!eof) {
                if (rdr.ready()) {
                    current = rdr.readLine();
                    reccount++;
                } else {
                    eof = true;
                    current = null;
                    rdr.close();
                }
            } else {
                current = null;
            }
        } catch (IOException ioe) {
            logger.info("End of file: " + filename);
            eof = true;
        }
    }

    protected String current = null;

    private String filename = null;
    private boolean eof = true;
    private BufferedReader rdr = null;
    private long reccount = 0;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("RecordFile");

}
