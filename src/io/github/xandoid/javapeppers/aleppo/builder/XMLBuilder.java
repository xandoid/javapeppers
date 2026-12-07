/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.builder;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

import java.util.Iterator;
import java.util.Map.Entry;

/**
 * The XMLBuilder class converts a RecordCapsule into a XML document. Both data
 * and meta-data are preserved in the resulting document. This is intended to be
 * a fairly lightweight operation in that a Document object is not created and
 * built using any DOM protocols, rather a simple string buffer is accumulated
 * and output.
 *
 * @author gfa
 */
public class XMLBuilder extends NullBuilder {

    /**
     * Default constructor. Will cause default behavior to not create a root tag
     * nor a standard XML document preamble.
     */
    public XMLBuilder() {
    }

    /**
     * Creates an instance of XMLBuilder that inserts a root document tag as
     * well as optionaly a standard XML preamble.
     *
     * @param root     A String to use for the root tag of the document
     * @param preamble If true, inserts a standard XML preamble.
     */
    public XMLBuilder(String root, boolean preamble) {
        rootName = root;
        doPreamble = preamble;
    }

    /**
     * This implementation of buildRecord creates a XML document (or fragment
     * depending on the value of the doPreamble and rootName
     *
     * @param rc A RecordCapsule object.
     * @return A String object containing the XML representation of a
     * RecordCapsule.
     */

    public Object buildRecord(RecordCapsule rc) {
        String retval = null;

        if (rc != null) {
            StringBuilder sb = new StringBuilder();
            if (doPreamble) {
                sb.append(writeXMLPreamble());
            }

            // Open a root level tag if specified, otherwise assume we are just
            // outputting a document fragment
            if (rootName != null) {
                sb.append(openTag(rootName));
            }

            for (int i = 0; i < rc.getFieldCount(); i++) {
                DataCapsule dc = rc.getField(i);
                sb.append(openTag(dc));
                // Escaped so values with & or < stay well-formed; null is empty.
                if (dc.getData() != null) {
                    sb.append(escape(dc.getData().toString()));
                }
                sb.append(closeTag(dc.getName()));
            }

            // Close a root level tag if specified, otherwise assume we are
            // just
            // outputting a document fragment
            if (rootName != null) {
                sb.append(closeTag(rootName));
            }
            sb.append("\n");
            retval = sb.toString();
        }
        return retval;
    }

    protected static String closeTag(String tag) {
        return "</" + tag + ">";
    }

    protected static String openTag(String tag) {
        return "<" + tag + ">";
    }

    protected static String startTag(String tag) {
        return "<" + tag + " ";
    }

    protected static String endTag(String tag) {
        return ">";
    }

    protected static String openTag(DataCapsule dc) {
        String retval = null;
        StringBuilder sb = new StringBuilder();
        sb.append("<");
        sb.append(dc.getName() + " ");
        Iterator<Entry<String, Object>> it = dc.getAllMetaData();
        if (it != null) {
            while (it.hasNext()) {
                Entry<String, Object> entry = it.next();
                if (entry.getValue() != null) {
                    sb.append(addAttribute(entry.getKey(), entry.getValue().toString()));
                }
            }
        }
        sb.append(">");
        retval = sb.toString();
        return retval;
    }

    protected static String addAttribute(String name, String value) {
        String retval = null;
        retval = name + "=\"" + escape(value) + "\" ";
        return retval;
    }

    /** Escapes text for XML element content or a double-quoted attribute. */
    protected static String escape(String text) {
        StringBuilder sb = new StringBuilder(text.length());
        for (char c : text.toCharArray()) {
            switch (c) {
                case '&' -> sb.append("&amp;");
                case '<' -> sb.append("&lt;");
                case '>' -> sb.append("&gt;");
                case '"' -> sb.append("&quot;");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    protected static String writeXMLPreamble() {
        return "<?xml version=\"1.0\" encoding=\"utf-8\" ?>";
    }

    protected String rootName = null; //$NON-NLS-1$
    protected boolean doPreamble = false;

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("rootname", "the name of the root element"),
                optional("dopreamble", "true to start with an XML declaration", "false").flag());
    }
}
