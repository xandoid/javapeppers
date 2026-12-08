package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.FlowNode;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

/**
 * Parses an XML element (as XMLDocReader reads them) into a record named by
 * its name attribute, or by the element itself, with a field for each child
 * element, holding that element.
 */
public class XMLNodeParser extends FlowNode implements RecordParser {

    public RecordCapsule parseRecord(Object input) {
        RecordCapsule retval = null;
        if (input instanceof Node) {
            Node n = (Node) input;
            // Named by its "name" attribute, or by the element itself if it has none.
            Node nameAttr = n.getAttributes() != null ? n.getAttributes().getNamedItem("name") : null;
            retval = new RecordCapsule(nameAttr != null ? nameAttr.getNodeValue() : n.getNodeName(), null);
            NodeList nl = n.getChildNodes();
            for (int i = 0; i < nl.getLength(); i++) {
                Node child = nl.item(i);
                if (!child.getNodeName().trim().equals("#text")) {
                    retval.addDataCapsule(new DataCapsule(child.getNodeName(), child), false);
                }
            }
        } else {
            logger.error("Unexpected input object:" + input);
        }
        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("XMLNodeParser");

    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
