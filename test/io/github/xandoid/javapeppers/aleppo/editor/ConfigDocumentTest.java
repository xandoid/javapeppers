package io.github.xandoid.javapeppers.aleppo.editor;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** ConfigDocument changes only the text it must. */
class ConfigDocumentTest {

    private static final String CONFIG = """
            <?xml version="1.0" encoding="UTF-8"?>
            <!-- Orders, nightly. -->
            <dataflow>
              <connector class="a.Connector" minrows='1'>
                <source class="a.Source">
                  <!-- the export -->
                  <reader class="a.Reader" file="in.csv"   encoding="UTF-8"/>
                </source>
                <process>
                  <filter class="a.F1"/>
                  <filter class="a.F2"/>
                  <filter class="a.F3"/>
                </process>
                <destination>
                  <writer class="a.Writer" file="out &amp; more.csv"/>
                </destination>
              </connector>
            </dataflow>
            """;

    private static ConfigDocument doc() throws Exception {
        return ConfigDocument.parse(CONFIG);
    }

    private static ConfigDocument.Element at(ConfigDocument d, Integer... path) {
        return d.find(List.of(path));
    }

    @Test
    void readsElementsAndAttributesInOrder() throws Exception {
        ConfigDocument d = doc();
        ConfigDocument.Element reader = at(d, 0, 0, 0);

        assertEquals("dataflow", d.root().name());
        assertEquals("reader", reader.name());
        assertEquals(List.of("class", "file", "encoding"), List.copyOf(reader.values().keySet()));
        assertEquals("out & more.csv", at(d, 0, 2, 0).get("file"), "entities are decoded");
        assertEquals("1", at(d, 0).get("minrows"), "single quotes too");
        assertEquals(3, at(d, 0, 1).children("filter").size());
        assertEquals(List.of(0, 1, 2), at(d, 0, 1, 2).path());
        assertEquals(CONFIG, d.text());
    }

    @Test
    void changingAValueChangesOnlyThatValue() throws Exception {
        ConfigDocument d = doc();

        d.setAttribute(at(d, 0, 0, 0), "file", "orders.csv");

        assertEquals(CONFIG.replace("file=\"in.csv\"", "file=\"orders.csv\""), d.text());
    }

    @Test
    void aValueKeepsItsQuotesAndIsEscapedForThem() throws Exception {
        ConfigDocument d = doc();

        d.setAttribute(at(d, 0), "minrows", "it's");
        d.setAttribute(at(d, 0, 2, 0), "file", "a\"b<c&d.csv");

        assertTrue(d.text().contains("minrows='it&apos;s'"), d.text());
        assertTrue(d.text().contains("file=\"a&quot;b&lt;c&amp;d.csv\""), d.text());
        assertEquals("it's", at(d, 0).get("minrows"));
        assertEquals("a\"b<c&d.csv", at(d, 0, 2, 0).get("file"));
    }

    @Test
    void aNewAttributeGoesAfterTheLastOne() throws Exception {
        ConfigDocument d = doc();

        d.setAttribute(at(d, 0, 1, 0), "field", "STATUS");
        d.setAttribute(at(d, 0, 2), "maxrows", "10");

        assertEquals(CONFIG.replace("<filter class=\"a.F1\"/>", "<filter class=\"a.F1\" field=\"STATUS\"/>")
                .replace("<destination>", "<destination maxrows=\"10\">"), d.text());
    }

    @Test
    void removingAnAttributeTakesTheSpaceBeforeIt() throws Exception {
        ConfigDocument d = doc();

        d.removeAttribute(at(d, 0, 0, 0), "file");
        d.removeAttribute(at(d, 0, 0, 0), "missing");

        assertEquals(CONFIG.replace(" file=\"in.csv\"", ""), d.text(), "the spaces after it stay");
    }

    @Test
    void aChildIsAddedOnItsOwnLineAtTheDocumentsIndent() throws Exception {
        ConfigDocument d = doc();

        List<Integer> path = d.addChild(at(d, 0, 1), 1, "<transform class=\"a.T\"/>");

        assertEquals(List.of(0, 1, 1), path);
        assertEquals("transform", d.find(path).name());
        assertEquals(CONFIG.replace("      <filter class=\"a.F2\"/>",
                "      <transform class=\"a.T\"/>\n      <filter class=\"a.F2\"/>"), d.text());
    }

    @Test
    void aChildCanBeAddedLast() throws Exception {
        ConfigDocument d = doc();

        d.addChild(at(d, 0, 2), 1, "<writer class=\"a.W2\">\n  <record name=\"r\"/>\n</writer>");

        String writer = "      <writer class=\"a.Writer\" file=\"out &amp; more.csv\"/>\n";
        assertEquals(CONFIG.replace(writer, writer
                + "      <writer class=\"a.W2\">\n        <record name=\"r\"/>\n      </writer>\n"), d.text());
    }

    @Test
    void aSelfClosingParentIsOpenedUp() throws Exception {
        ConfigDocument d = doc();

        d.addChild(at(d, 0, 1, 2), 0, "<record name=\"r\"/>");

        assertEquals(CONFIG.replace("      <filter class=\"a.F3\"/>",
                "      <filter class=\"a.F3\">\n        <record name=\"r\"/>\n      </filter>"), d.text());
    }

    @Test
    void anEmptyParentOnOneLineGetsLinesOfItsOwn() throws Exception {
        ConfigDocument d = ConfigDocument.parse("<dataflow>\n  <connector class=\"c\"><process></process></connector>\n</dataflow>\n");

        d.addChild(d.find(List.of(0, 0)), 0, "<filter class=\"f\"/>");

        // Indented one step from the line it's on.
        assertEquals("<dataflow>\n  <connector class=\"c\"><process>\n    <filter class=\"f\"/>\n  </process></connector>\n</dataflow>\n",
                d.text());
    }

    @Test
    void removingAnElementTakesItsLines() throws Exception {
        ConfigDocument d = doc();

        d.removeElement(at(d, 0, 1, 1));

        assertEquals(CONFIG.replace("      <filter class=\"a.F2\"/>\n", ""), d.text());
    }

    @Test
    void anElementSharingALineIsRemovedAlone() throws Exception {
        ConfigDocument d = ConfigDocument.parse("<a><b/><c/></a>");

        d.removeElement(d.find(List.of(0)));

        assertEquals("<a><c/></a>", d.text());
    }

    @Test
    void elementsMoveWithTheirLines() throws Exception {
        ConfigDocument d = doc();

        List<Integer> path = d.moveElement(at(d, 0, 1, 2), -1);

        assertEquals(List.of(0, 1, 1), path);
        assertEquals(CONFIG.replace("      <filter class=\"a.F2\"/>\n      <filter class=\"a.F3\"/>",
                "      <filter class=\"a.F3\"/>\n      <filter class=\"a.F2\"/>"), d.text());
        assertEquals(List.of(0, 1, 0), d.moveElement(at(d, 0, 1, 0), -1), "the first can't move up");
    }

    @Test
    void movingKeepsACommentInPlace() throws Exception {
        ConfigDocument d = ConfigDocument.parse("<p>\n  <a/>\n  <!-- between -->\n  <b/>\n</p>\n");

        d.moveElement(d.find(List.of(1)), -1);

        assertEquals("<p>\n  <b/>\n  <!-- between -->\n  <a/>\n</p>\n", d.text());
    }

    @Test
    void windowsLineEndingsAreKept() throws Exception {
        ConfigDocument d = ConfigDocument.parse("<p>\r\n  <a/>\r\n  <b/>\r\n</p>\r\n");

        d.removeElement(d.find(List.of(0)));

        assertEquals("<p>\r\n  <b/>\r\n</p>\r\n", d.text());
    }

    @Test
    void anElementHandleFromBeforeAChangeStillFindsItsElement() throws Exception {
        ConfigDocument d = doc();
        ConfigDocument.Element writer = at(d, 0, 2, 0);

        d.setAttribute(at(d, 0, 0, 0), "file", "a-much-longer-file-name.csv");
        d.setAttribute(writer, "file", "x.csv");

        assertEquals("x.csv", at(d, 0, 2, 0).get("file"));
    }

    @Test
    void badXmlIsReportedWithItsLine() {
        ConfigDocument.ParseException e = assertThrows(ConfigDocument.ParseException.class,
                () -> ConfigDocument.parse("<dataflow>\n  <connector class=\"c\">\n</dataflow>\n"));

        assertEquals(3, e.line());
        assertTrue(e.getMessage().contains("</dataflow> closes <connector>"), e.getMessage());
        assertThrows(ConfigDocument.ParseException.class, () -> ConfigDocument.parse("<!DOCTYPE x><x/>"));
        assertThrows(ConfigDocument.ParseException.class, () -> ConfigDocument.parse("<x a=\"1\" a=\"2\"/>"));
        assertThrows(ConfigDocument.ParseException.class, () -> ConfigDocument.parse("<x a=1/>"));
        assertThrows(ConfigDocument.ParseException.class, () -> ConfigDocument.parse("<x/><y/>"));
        assertThrows(ConfigDocument.ParseException.class, () -> ConfigDocument.parse("<x a=\"&nope;\"/>"));
    }

    @Test
    void cdataAndCommentsInsideElementsAreSkipped() throws Exception {
        ConfigDocument d = ConfigDocument.parse("<a><![CDATA[<not-an-element/>]]><!-- <nor/> --><b/></a>");

        assertEquals(1, d.root().children().size());
        assertEquals("b", d.root().children().get(0).name());
        assertNull(d.find(List.of(1)));
    }
}
