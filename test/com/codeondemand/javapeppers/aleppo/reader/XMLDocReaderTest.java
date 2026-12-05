package com.codeondemand.javapeppers.aleppo.reader;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Element;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.readAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** XMLDocReader parses an XML file and returns each element with a given name, one per read. */
class XMLDocReaderTest {

    @TempDir
    Path dir;

    private Path doc() throws IOException {
        return Files.writeString(dir.resolve("doc.xml"), """
                <orders>
                  <item id="1">apple</item>
                  <other/>
                  <item id="2">pear</item>
                </orders>
                """);
    }

    @Test
    void returnsEachNamedElementInDocumentOrder() throws IOException {
        XMLDocReader reader = new XMLDocReader();
        reader.initialize(params());
        reader.initialize(doc().toString(), "item");

        List<Object> items = readAll(reader);

        assertEquals(List.of("1", "2"), items.stream().map(n -> ((Element) n).getAttribute("id")).toList());
        assertEquals(List.of("apple", "pear"), items.stream().map(n -> ((Element) n).getTextContent()).toList());
    }

    @Test
    void returnsNothingWhenNoElementHasTheName() throws IOException {
        XMLDocReader reader = new XMLDocReader();
        reader.initialize(params());
        reader.initialize(doc().toString(), "missing");

        assertEquals(List.of(), readAll(reader));
    }

    @Disabled("Bug: if no document was loaded, read() throws a NullPointerException. "
            + "That happens for a missing or malformed file, and always when the reader "
            + "is set up from a dataflow config: the inherited doInitialization() only "
            + "opens the file and never parses it (there's no way to name the element).")
    @Test
    void readDoesNotThrowWhenNoDocumentWasLoaded() throws IOException {
        XMLDocReader missing = new XMLDocReader();
        missing.initialize(params());
        missing.initialize(dir.resolve("missing.xml").toString(), "item");

        XMLDocReader fromConfig = new XMLDocReader();
        fromConfig.initialize(params("file", doc().toString()));

        assertDoesNotThrow(missing::read);
        assertDoesNotThrow(fromConfig::read);
    }
}
