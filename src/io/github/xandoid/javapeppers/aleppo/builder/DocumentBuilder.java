/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import com.itextpdf.text.Document;

public class DocumentBuilder extends NullBuilder {

    public Object buildHeader(RecordCapsule r) {
        return null;
    }

    public Object buildRecord(RecordCapsule r) {
        Document doc = new Document();
        doc.addAuthor("gfa");
        doc.addSubject("test subject");
        return doc;
    }
//	private static org.apache.commons.logging.Log logger = LogFactory
//	.getLog(DocumentBuilder.class);

    @Override
    public boolean doInitialization() {
        // TODO Auto-generated method stub
        return false;
    }

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.NONE;
    }
}
