package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.testsupport.LogCapture;
import com.itextpdf.text.Document;
import com.itextpdf.text.pdf.PdfWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** NullWriter, StdDestinationWriter, LogRecordWriter and PDFWriter. */
class SimpleWritersTest {

    @TempDir
    Path dir;

    private final PrintStream originalOut = System.out;

    @AfterEach
    void restoreStdout() {
        System.setOut(originalOut);
    }

    @Test
    void nullWriterAcceptsEverything() {
        NullWriter w = new NullWriter();

        assertTrue(w.write("anything"));
        assertTrue(w.write(null));
        assertTrue(w.reset());
        assertTrue(w.close());
    }

    @Test
    void stdDestinationWriterWritesEachRecordTrimmedToStandardOutput() {
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
        StdDestinationWriter w = new StdDestinationWriter(); // binds to System.out when created

        assertTrue(w.write("  a  "));
        assertTrue(w.write("b\n"));
        assertFalse(w.write(null));
        w.close();

        assertEquals("a\nb\n", captured.toString(StandardCharsets.UTF_8));
    }

    @Test
    void logRecordWriterLogsEachRecordAtInfo() {
        try (LogCapture log = LogCapture.of("LogRecordWriter")) {
            LogRecordWriter w = new LogRecordWriter();

            assertTrue(w.write("a|1"));

            assertEquals(List.of("a|1"), log.messages());
        }
    }

    @Test
    void pdfWriterWritesIntoTheDocumentItIsGiven() throws Exception {
        // PDFWriter is a demonstration: it ignores the record's content and
        // writes a fixed sample report into whatever iText Document it gets.
        Path pdf = dir.resolve("out.pdf");
        Document doc = new Document();
        try (OutputStream out = Files.newOutputStream(pdf)) {
            PdfWriter.getInstance(doc, out);

            assertTrue(new PDFWriter().write(doc));
        }

        byte[] bytes = Files.readAllBytes(pdf);
        assertTrue(bytes.length > 0);
        assertEquals("%PDF", new String(bytes, 0, 4, StandardCharsets.US_ASCII));
    }

    @Test
    void pdfWriterRejectsAnythingButADocument() {
        assertFalse(new PDFWriter().write("not a document"));
    }
}
