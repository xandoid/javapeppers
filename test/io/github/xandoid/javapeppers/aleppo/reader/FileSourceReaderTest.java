package io.github.xandoid.javapeppers.aleppo.reader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.zip.GZIPOutputStream;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.readAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FileSourceReader reads a text file a line at a time; GZipDataFileReader does the same for .gz files. */
class FileSourceReaderTest {

    @TempDir
    Path dir;

    private static FileSourceReader open(FileSourceReader reader, Path file) {
        reader.initialize(params("file", file.toString()));
        return reader;
    }

    @Test
    void readsEachLineThenNull() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "a\nb\nc\n");

        assertEquals(List.of("a", "b", "c"), readAll(open(new FileSourceReader(), file)));
    }

    @Test
    void skipsBlankLines() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "a\n\n   \nb\n");

        assertEquals(List.of("a", "b"), readAll(open(new FileSourceReader(), file)));
    }

    @Test
    void readsALastLineWithoutANewline() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "a\nb");

        assertEquals(List.of("a", "b"), readAll(open(new FileSourceReader(), file)));
    }

    @Test
    void linesAreNotTrimmed() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "  a  \n");

        assertEquals(List.of("  a  "), readAll(open(new FileSourceReader(), file)));
    }

    @Test
    void acceptsAFileUri() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "a\n");

        FileSourceReader reader = new FileSourceReader();
        reader.initialize(params("file", file.toUri().toString())); // file:///...

        assertEquals(List.of("a"), readAll(reader));
    }

    @Test
    void aMissingFileFailsToInitializeAndReadsNothing() {
        FileSourceReader reader = new FileSourceReader();

        assertFalse(reader.initialize(params("file", dir.resolve("missing.txt").toString())));
        assertNull(reader.read());
    }

    @Test
    void anEmptyFileReadsNothing() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "");

        assertEquals(List.of(), readAll(open(new FileSourceReader(), file)));
    }

    @Test
    void resetStartsAgainFromTheTop() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "a\nb\n");
        FileSourceReader reader = open(new FileSourceReader(), file);
        readAll(reader);

        assertTrue(reader.reset());
        assertEquals(List.of("a", "b"), readAll(reader));
    }

    @Test
    void gzipReaderReadsTheLinesOfACompressedFile() throws IOException {
        Path file = dir.resolve("in.txt.gz");
        try (OutputStream out = new GZIPOutputStream(Files.newOutputStream(file))) {
            out.write("a\n\nb\n".getBytes(StandardCharsets.UTF_8));
        }

        assertEquals(List.of("a", "b"), readAll(open(new GZipDataFileReader(), file)));
    }
}
