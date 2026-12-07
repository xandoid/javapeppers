package io.github.xandoid.javapeppers.habanero.util.xml;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;

/**
 * Creates XML parsers hardened against XML External Entity (XXE) attacks.
 * <p>
 * Documents may still contain a DOCTYPE, but external entities, external
 * DTDs/schemas and XInclude are never resolved, so a crafted document cannot
 * read local files or make network requests while it is parsed.
 */
public final class SafeXmlParsers {

    private SafeXmlParsers() {
    }

    public static DocumentBuilderFactory newDocumentBuilderFactory() throws ParserConfigurationException {
        DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
        dbf.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        dbf.setFeature("http://xml.org/sax/features/external-general-entities", false);
        dbf.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        dbf.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
        dbf.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        dbf.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        dbf.setXIncludeAware(false);
        // Internal entities (<!ENTITY x 'text'>) still expand; FEATURE_SECURE_PROCESSING caps expansion size.
        return dbf;
    }

    public static DocumentBuilder newDocumentBuilder() throws ParserConfigurationException {
        return newDocumentBuilderFactory().newDocumentBuilder();
    }
}
