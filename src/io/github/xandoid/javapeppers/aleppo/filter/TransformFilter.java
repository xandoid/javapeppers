package io.github.xandoid.javapeppers.aleppo.filter;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.builder.XMLBuilder;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.xml.XMLTransformerFactory;
import net.sf.saxon.s9api.*;
import org.apache.logging.log4j.LogManager;

import javax.xml.transform.stream.StreamSource;
import java.io.StringReader;
import java.io.StringWriter;

/**
 * Filters records with an XSLT stylesheet, named by the file setting (on the
 * classpath). Each record is turned into XML, as XMLBuilder writes it: a
 * {@code <record>} element with an element per field, named after the field
 * and holding its value. The stylesheet runs on that document, and the record
 * passes if what it outputs is {@code true} (in any case, ignoring spaces);
 * anything else drops it. For example, to pass records whose STATUS is
 * "open":
 * <pre>
 * &lt;xsl:stylesheet version="2.0" xmlns:xsl="http://www.w3.org/1999/XSL/Transform"&gt;
 *     &lt;xsl:output method="text"/&gt;
 *     &lt;xsl:template match="/"&gt;
 *         &lt;xsl:value-of select="/record/STATUS = 'open'"/&gt;
 *     &lt;/xsl:template&gt;
 * &lt;/xsl:stylesheet&gt;
 * </pre>
 * A record whose field names aren't valid XML names, or that the stylesheet
 * fails on, is dropped and logged. (Before 2.0 this filter loaded its
 * stylesheet but passed every record.)
 */
public class TransformFilter extends RecordFilter {

    @Override
    protected synchronized RecordCapsule filterRecord(RecordCapsule input) {
        if (xformer == null || input == null) {
            return null;
        }
        String xml = (String) new XMLBuilder("record", false).buildRecord(input);
        try {
            XdmNode doc = processor.newDocumentBuilder().build(new StreamSource(new StringReader(xml)));
            StringWriter out = new StringWriter();
            xformer.setInitialContextNode(doc);
            Serializer serializer = new Serializer(); // Saxon 9.1: no Processor.newSerializer
            serializer.setOutputWriter(out);
            xformer.setDestination(serializer);
            xformer.transform();
            return out.toString().trim().equalsIgnoreCase("true") ? input : null;
        } catch (SaxonApiException e) {
            logger.error("TransformFilter dropped record " + input.getName() + ": " + e.getMessage());
            return null;
        }
    }

    public boolean doInitialization() {
        if (pmap.containsKey("file") && pmap.get("file") instanceof String file) {
            XsltExecutable x = XMLTransformerFactory.createS9APIExecutable(processor, file);
            if (x == null) {
                logger.error("TransformFilter couldn't load the stylesheet " + file);
                return false;
            }
            xformer = x.load();
            return true;
        }
        logger.error("TransformFilter needs a file setting naming its stylesheet");
        return false;
    }

    private final Processor processor = new Processor(false);

    private XsltTransformer xformer = null;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("TransformFilter");

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("file", "the XSLT stylesheet that decides, on the classpath: output true to pass a record").file());
    }
}
