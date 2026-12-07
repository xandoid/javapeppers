package io.github.xandoid.javapeppers.habanero.util.xml;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Document;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * SafeXmlParsers configures DOM parsing so a document can't make the parser
 * read local files or fetch URLs (XXE), while ordinary XML still parses.
 */
class SafeXmlParsersTest {

    @TempDir
    Path dir;

    private static String parseText(String xml) {
        try {
            Document doc = SafeXmlParsers.newDocumentBuilder()
                    .parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
            return doc.getDocumentElement().getTextContent();
        } catch (Exception e) {
            return "rejected: " + e.getMessage();
        }
    }

    @Test
    void parsesOrdinaryXml() {
        assertEquals("hello", parseText("<a><b>hello</b></a>"));
    }

    @Test
    void internalEntitiesStillExpand() {
        assertEquals("hi there", parseText("<!DOCTYPE a [<!ENTITY who 'there'>]><a>hi &who;</a>"));
    }

    @Test
    void anExternalEntityCannotReadALocalFile() throws IOException {
        Path secret = Files.writeString(dir.resolve("secret.txt"), "TOP-SECRET");
        String xml = "<!DOCTYPE a [<!ENTITY x SYSTEM '" + secret.toUri() + "'>]><a>&x;</a>";

        String result = parseText(xml);

        assertFalse(result.contains("TOP-SECRET"), "the file's contents leaked: " + result);
    }

    @Test
    void anExternalDtdIsNotFetched() throws IOException {
        Path dtd = Files.writeString(dir.resolve("evil.dtd"), "<!ENTITY leak 'FROM-DTD'>");
        String xml = "<!DOCTYPE a SYSTEM '" + dtd.toUri() + "'><a>x</a>";

        assertFalse(parseText(xml).contains("FROM-DTD"));
    }
}
