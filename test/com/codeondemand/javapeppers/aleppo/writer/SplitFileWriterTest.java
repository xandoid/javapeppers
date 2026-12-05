package com.codeondemand.javapeppers.aleppo.writer;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SplitFileWriter spreads records over N files, named base + index + suffix,
 * choosing the file from each record's "split" field. GZIPDataFileWriter does
 * the same with gzip-compressed files.
 */
class SplitFileWriterTest {

    @TempDir
    Path dir;

    private static <W extends SplitFileWriter> W init(W w, Path base, String... params) {
        w.setPmap(params(params));
        w.setProperties(new Properties());
        w.initialize(base.toString(), false);
        return w;
    }

    private static String gunzip(Path file) throws IOException {
        try (InputStream in = new GZIPInputStream(Files.newInputStream(file))) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    void routesRecordsByTheirSplitField() throws IOException {
        SplitFileWriter w = init(new SplitFileWriter(), dir.resolve("out"), "splits", "2", "suffix", ".txt", "field", "V");

        w.write(record("V", "a", "split", 0));
        w.write(record("V", "b", "split", 1));
        w.write(record("V", "c", "split", 1));
        assertTrue(w.close());

        assertEquals(List.of("a"), Files.readAllLines(dir.resolve("out0.txt")));
        assertEquals(List.of("b", "c"), Files.readAllLines(dir.resolve("out1.txt")));
    }

    @Test
    void recordsWithoutASplitFieldGoToTheFirstFile() throws IOException {
        SplitFileWriter w = init(new SplitFileWriter(), dir.resolve("out"), "splits", "2", "field", "V");

        w.write(record("V", "a"));
        w.close();

        assertEquals(List.of("a"), Files.readAllLines(dir.resolve("out0")));
    }

    @Test
    void fieldsAndDelimiterWriteSeveralFieldsPipeTerminated() throws IOException {
        SplitFileWriter w = init(new SplitFileWriter(), dir.resolve("out"), "splits", "1",
                "fields", "A,B,C", "delimiter", ",");

        w.write(record("A", "x", "C", "z"));
        w.close();

        // Fields are always joined (and ended) with "|"; a missing field is an empty value.
        assertEquals(List.of("x||z|"), Files.readAllLines(dir.resolve("out0")));
    }

    @Test
    void gzipWriterWritesCompressedFiles() throws IOException {
        GZIPDataFileWriter w = init(new GZIPDataFileWriter(), dir.resolve("out"), "splits", "1", "suffix", ".gz", "field", "V");

        w.write(record("V", "a"));
        w.write(record("V", "b"));
        assertTrue(w.close());

        assertEquals("a\nb\n", gunzip(dir.resolve("out0.gz")));
    }

    @Disabled("Bug: without a splits parameter the writer arrays are never allocated, so "
            + "initialize() throws a NullPointerException. That includes "
            + "GZIPDataFileWriter as ConfigurationLoader sets it up from a plain "
            + "<writer class=\"...GZIPDataFileWriter\" file=\"...\"/>.")
    @Test
    void withoutSplitsEverythingGoesToOneFile() throws IOException {
        SplitFileWriter split = init(new SplitFileWriter(), dir.resolve("plain"), "field", "V");
        GZIPDataFileWriter gzip = init(new GZIPDataFileWriter(), dir.resolve("zipped"), "field", "V");

        assertTrue(split.write(record("V", "a")));
        assertTrue(gzip.write(record("V", "b")));
        split.close();
        gzip.close();

        try (Stream<Path> files = Files.list(dir)) {
            assertEquals(2, files.count());
        }
    }

    @Disabled("Bug: write() casts every record to RecordCapsule to look for a split "
            + "field, so a record already built as a String (for example by "
            + "DelimiterBuilder) throws a ClassCastException.")
    @Test
    void aStringRecordIsWrittenAsIs() throws IOException {
        SplitFileWriter w = init(new SplitFileWriter(), dir.resolve("out"), "splits", "1");

        assertDoesNotThrow(() -> w.write("a|b\n"));
        w.close();

        assertEquals(List.of("a|b"), Files.readAllLines(dir.resolve("out0")));
    }
}
