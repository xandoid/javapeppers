package io.github.xandoid.javapeppers.aleppo.reader;

import io.github.xandoid.javapeppers.habanero.util.event.ListenerList;
import org.apache.logging.log4j.LogManager;
import org.apache.poi.hssf.eventusermodel.HSSFEventFactory;
import org.apache.poi.hssf.eventusermodel.HSSFListener;
import org.apache.poi.hssf.eventusermodel.HSSFRequest;
import org.apache.poi.hssf.record.*;
import org.apache.poi.hssf.record.Record;
import org.apache.poi.poifs.filesystem.DocumentInputStream;
import org.apache.poi.poifs.filesystem.POIFSFileSystem;

import java.io.FileInputStream;
import java.io.IOException;
import java.util.ArrayList;

/**
 * This example shows how to use the event API for reading a file.
 */
public class ExcelReaderEventModel implements HSSFListener, Runnable {

    /** Told as each data row becomes available, and when the sheet is done. */
    public interface Listener {
        void rowAvailable(ExcelReaderEventModel model);

        void readingFinished(ExcelReaderEventModel model);
    }

    public void addListener(Listener listener) {
        listeners.add(listener);
    }

    public void removeListener(Listener listener) {
        listeners.remove(listener);
    }

    private final ListenerList<Listener> listeners = new ListenerList<>();

    private SSTRecord sstrec;

    private FileInputStream fin = null;
    private DocumentInputStream din = null;
    HSSFEventFactory factory = null;

    public void initializeModel(String file, int sheet) {
        // create a new file input stream with the input file specified
        // at the command line

        try {
            fin = new FileInputStream(file);

            // create a new org.apache.poi.poifs.filesystem.Filesystem
            POIFSFileSystem poifs = new POIFSFileSystem(fin);

            // get the Workbook (excel part) stream in a InputStream
            din = poifs.createDocumentInputStream("Workbook");

            // lazy listen for ALL records with the listener shown above
            this.setSheetToListenFor(sheet);

            // create our event factory
            factory = new HSSFEventFactory();

        } catch (IOException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }

    }

    public void startProcess() {
        if (factory == null) {
            // initializeModel couldn't open the workbook (already logged).
            logger.error("No workbook to read");
            finished();
            return;
        }
        // construct out HSSFRequest object
        HSSFRequest req = new HSSFRequest();

        req.addListenerForAllRecords(this);

        // process our events based on the document input stream
        factory.processEvents(req, din);

        // Hand over the last row if the sheet's EOF record didn't already.
        flushPendingRow();

        finished();
    }

    public void finished() {
        // once all the events are processed close our file input stream
        try {
            if (fin != null) {
                fin.close();
            }
        } catch (IOException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }
        // and our document input stream (don't want to leak these!)
        if (din != null) {
            din.close();
        }
        finished = true;

    }

    /**
     * This method istens for incoming records and handles them as required.
     *
     * @param record The record that was found while reading.
     */
    public void processRecord(Record record) {

        if (record.getSid() == SSTRecord.sid) {
            sstrec = (SSTRecord) record;
        }

        if (record.getSid() == BOFRecord.sid) {
            if (((BOFRecord) record).getType() == BOFRecord.TYPE_WORKSHEET) {
                sheetcount++;
                rowcount = 0;
                pendingRow = -1;
            }
        }

        if (slist.contains(sheetcount)) {
            // Cells arrive row by row. When a cell for a new row shows up,
            // the previous row is complete, so hand it over first.
            int row = rowOf(record);
            if (row >= 0 && row != pendingRow) {
                flushPendingRow();
                pendingRow = row;
            }

            // System.out.println( "sid: "+ record.getSid());
            switch (record.getSid()) {
                // the BOFRecord can represent either the beginning of a sheet or
                // the workbook
                case BOFRecord.sid:
                    BOFRecord bof = (BOFRecord) record;
                    if (bof.getType() == BOFRecord.TYPE_WORKBOOK) {
                        // System.out.println("Encountered workbook");
                        // assigned to the class level member
                    } else if (bof.getType() == BOFRecord.TYPE_WORKSHEET) {
                        System.out.println("Encountered sheet reference");
                    }
                    break;
                case BoundSheetRecord.sid:
                    BoundSheetRecord bsr = (BoundSheetRecord) record;
                    // System.out.println("New sheet named: " + bsr.getSheetname());
                    logger.debug("New sheet named: " + bsr.getSheetname());
                    break;

                case BlankRecord.sid:
                    BlankRecord blkrec = (BlankRecord) record;
                    currentColumn = blkrec.getColumn();
                    if (currentColumn < currentRow.length) {
                        currentRow[currentColumn] = "";
                    }
                    break;
                case BoolErrRecord.sid:
                    BoolErrRecord boolrec = (BoolErrRecord) record;
                    currentColumn = boolrec.getColumn();
                    break;

                case RowRecord.sid:
                    RowRecord rowrec = (RowRecord) record;
                    if (currentRow == null) {
                        if (lastColumn < 0) {
                            lastColumn = rowrec.getLastCol();
                        }
                        currentRow = new Object[lastColumn];
                    }
                    break;
                case MulBlankRecord.sid:
                    MulBlankRecord mblkrec = (MulBlankRecord) record;
                    currentColumn = mblkrec.getLastColumn();
                    break;
                case NumberRecord.sid:
                    NumberRecord numrec = (NumberRecord) record;
                    if (numrec.getColumn() < currentRow.length) {
                        currentRow[numrec.getColumn()] = Double.valueOf(numrec.getValue()).toString();
                        //System.out.println("adding " + numrec.getValue());
                        data_record = true;
                        currentColumn = numrec.getColumn();
                    }
                    break;
                // SSTRecords store a array of unique strings used in Excel.
                case SSTRecord.sid:
                    sstrec = (SSTRecord) record;
                    // for (int k = 0; k < sstrec.getNumUniqueStrings(); k++) {
                    // System.out.println("String table value " + k + " = "
                    // + sstrec.getString(k));
                    // }
                    break;
                case LabelSSTRecord.sid:
                    LabelSSTRecord lrec = (LabelSSTRecord) record;
                    currentColumn = lrec.getColumn();
                    if (currentColumn <= currentRow.length - 1) {
                        currentRow[lrec.getColumn()] = sstrec.getString(lrec.getSSTIndex());
                        data_record = true;
                        //System.out.println("adding "
                        //+ sstrec.getString(lrec.getSSTIndex()));
                    }
                    break;
            }
            if (record.getSid() == EOFRecord.sid) {
                // End of the sheet: hand over its last row.
                flushPendingRow();
            }
        }
    }

    /** The sheet row a cell record belongs to, or -1 if the record isn't a cell. */
    private static int rowOf(Record record) {
        if (record instanceof CellValueRecordInterface cell) {
            return cell.getRow();
        }
        if (record instanceof MulBlankRecord mulBlank) {
            return mulBlank.getRow();
        }
        return -1;
    }

    /**
     * Hands the row collected so far to the listeners, if it has any data and
     * is past the start row, and waits until the reader has taken it. Rows
     * are emitted when complete, whichever columns they have values in.
     */
    private void flushPendingRow() {
        if (data_record) {
            if (rowcount >= startRow) {
                // Must be cleared before notifying, or the reader's
                // setContinue(true) could be overwritten and we'd wait forever.
                continue_flg = false;

                retRow = new Object[currentRow.length];
                for (int i = 0; i < currentRow.length; i++) {
                    if (currentRow[i] != null) {
                        retRow[i] = currentRow[i].toString();
                    }
                }

                listeners.fire(l -> l.rowAvailable(this));
                while (!continue_flg) {
                    Thread.yield();
                }
            }
            rowcount++;
        }
        if (currentRow != null) {
            java.util.Arrays.fill(currentRow, null);
        }
        currentColumn = 0;
        data_record = false;
    }

    public void setSheetToListenFor(int num) {
        slist.add(num);
    }

    public void setContinue(boolean b) {
        synchronized (continue_lock) {
            continue_flg = b;
        }
    }

    public void setStartRow(int row) {
        startRow = row;
    }

    public void setLastColumn(int col) {
        lastColumn = col;
    }

    private ArrayList<Integer> slist = new ArrayList<>();
    private int sheetcount = 0;
    private int startRow = 0;
    private int rowcount = 0;
    private Object[] currentRow = null;
    private Object[] retRow = null;
    private int currentColumn = 0;
    private int lastColumn = -1;
    private int pendingRow = -1;
    private volatile boolean continue_flg = true;
    private volatile boolean finished = false;
    private boolean data_record = false;
    private final Object continue_lock = new Object();

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("ExcelReaderEventModel");

    public void run() {
        try {
            startProcess();
        } catch (RuntimeException e) {
            logger.error("Error reading workbook: " + e);
        } finally {
            // Always signal the end, even after a failure; otherwise
            // ExcelEventReader.read() would wait forever for another row.
            listeners.fire(l -> l.readingFinished(this));
        }
    }

    public Object[] getCurrentRow() {
        return retRow;
    }
}
