package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import com.itextpdf.text.*;
import org.apache.logging.log4j.LogManager;

public class PDFWriter extends DestinationWriter {

    public boolean close() {
        return false;
    }

    public boolean reset() {
        return false;
    }

    public boolean write(Object data) {
        boolean retval = false;
        if (data instanceof Document) {
            try {
                Document doc = (Document) data;
                //PdfWriter wr = PdfWriter.getInstance((Document) data, new FileOutputStream(
                //		"example.pdf"));
                doc.open();
                Paragraph p = new Paragraph("Partner Performance Report:" + "\t\tExample, A\n\n", new Font(Font.getFamily("HELVETICA"), 18, Font.BOLDITALIC, new BaseColor(0, 0, 255)));
                doc.add(p);
                List list = new List(true, 20);
                list.setFirst(1);
                list.add(new ListItem("Contents of report"));
                List list2 = new List(true, 20);
                list2.setLettered(true);
                list2.add(new ListItem("Revenue action items"));
                list2.add(new ListItem("Signings"));
                list2.add(new ListItem("Utilization summary"));
                list.add(list2);
                doc.add(list);
                doc.add(new Chunk("\n\n\n\tTest document\n\t\t(created by io.github.xandoid.javapeppers.aleppo.writer.PDFWriter)"));
                doc.close();
            } catch (DocumentException e) {
                logger.error(e.toString());
            }
            retval = true;
        } else {
            logger.error("Invalid object passed to PDFWriter");
        }
        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("PDFWriter");

    @Override
    public void activate() {
        // TODO Auto-generated method stub

    }

    /** Takes no settings in a dataflow config; any it needs come from the properties file. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
