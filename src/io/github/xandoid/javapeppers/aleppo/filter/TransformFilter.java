package io.github.xandoid.javapeppers.aleppo.filter;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.xml.XMLTransformerFactory;
import net.sf.saxon.s9api.*;
import org.apache.logging.log4j.LogManager;

import javax.xml.transform.stream.StreamSource;
import java.io.StringReader;

/**
 * Meant to filter records with an XSLT stylesheet. It loads the stylesheet
 * named by the file setting, but passes every record: the filtering was never
 * implemented.
 */
public class TransformFilter extends RecordFilter {

    @Override
    protected RecordCapsule filterRecord(RecordCapsule input) {
        return input;
    }

    public boolean doInitialization() {
        boolean retval = false;
        Processor p = new Processor(false);
        if (pmap.containsKey("file") && pmap.get("file") instanceof String) {
            String file = (String) pmap.get("file");
            XsltExecutable x = XMLTransformerFactory.createS9APIExecutable(p, file);
            xformer = x.load();

            // We are building something from nothing, so start with a context document that
            // is basically empty
            String doc = AleppoMessages.getString("TransformFilter.0");
            DocumentBuilder db = p.newDocumentBuilder();

            retval = true;

            try {
                docnode = db.build(new StreamSource(new StringReader(doc)));
            } catch (SaxonApiException e) {
                logger.error(e.toString());
            }
        }

        return retval;
    }

    @SuppressWarnings("unused")
    private XsltTransformer xformer = null;

    @SuppressWarnings("unused")
    private XdmNode docnode = null;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("TransformFilter");

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("file", "an XSLT stylesheet").file());
    }
}
