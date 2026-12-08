package io.github.xandoid.javapeppers.aleppo.reader;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import org.apache.logging.log4j.LogManager;
import org.w3c.dom.Document;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;

import javax.xml.parsers.DocumentBuilder;
import io.github.xandoid.javapeppers.habanero.util.xml.SafeXmlParsers;
import javax.xml.parsers.ParserConfigurationException;
import java.io.IOException;

/**
 * Reads an XML document (the file setting) and returns each element named by
 * the nodename setting in turn, for XMLNodeParser to parse.
 */
public class XMLDocReader extends FileSourceReader {

    public XMLDocReader() {
    }

    /**
     * Set up from a dataflow config: the file parameter names the document
     * and nodename the element to return from each read.
     */
    @Override
    public boolean doInitialization() {
        String file = getParameter("file");
        String node = getParameter("nodename");
        if (file == null || node == null) {
            logger.error("XMLDocReader needs both file and nodename parameters");
            return false;
        }
        return initialize(file, node);
    }

    public boolean initialize(String filename, String nodename) {
        boolean retval = false;
        this.nodename = nodename;
        item = 0;
        retval = super.initialize(filename);
        try {
            dbldr = SafeXmlParsers.newDocumentBuilder();
        } catch (ParserConfigurationException e) {
            e.printStackTrace();
        }

        StringBuilder querysb = new StringBuilder();
        while (true) {
            String foo = (String) super.read();
            if (foo == null) {
                break;
            } else {
                querysb.append(foo.trim() + " ");
            }
        }
        String temp = querysb.toString();
        if (temp != null) {
            Document doc = null;
            try {
                doc = dbldr.parse(new InputSource(new java.io.StringReader(temp)));
                nlist = doc.getElementsByTagName(nodename);
            } catch (SAXException e) {
                logger.error("Error parsing input document:" + ":" + filename + ":" + e.toString());
            } catch (IOException e) {
                logger.error("Error reading input document:" + filename + ":" + e.toString());
            }
        }
        return retval;
    }

    public Object read() {
        Object retval = null;
        // nlist is null if the document couldn't be read or parsed.
        if (nlist != null && item < nlist.getLength()) {
            retval = nlist.item(item);
            item++;
        }
        return retval;
    }

    private int item = 0;
    @SuppressWarnings("unused")
    private String nodename = null;
    private DocumentBuilder dbldr = null;
    private NodeList nlist = null;
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("XMLDocReader");

    /** The settings this reader reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return super.settings().and(
                required("nodename", "the element to return from each read"));
    }
}
