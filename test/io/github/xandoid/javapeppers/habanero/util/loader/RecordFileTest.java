package io.github.xandoid.javapeppers.habanero.util.loader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** RecordFile reads a file a line at a time for the record loader. */
class RecordFileTest {

    @TempDir
    Path dir;

    private static List<String> drain(RecordFile f) {
        List<String> lines = new ArrayList<>();
        for (String line = f.getCurrentRecord(); line != null; line = f.getCurrentRecord()) {
            lines.add(line);
        }
        return lines;
    }

    @Test
    void readsEachLineInOrderThenReportsTheEnd() throws IOException {
        Path file = Files.writeString(dir.resolve("in.txt"), "a\nb\nc\n");
        RecordFile f = new RecordFile(file.toString());

        assertFalse(f.isEOF());
        assertEquals("a", f.getRecordKey(), "the first record is read on opening");
        assertEquals(List.of("a", "b", "c"), drain(f));
        assertTrue(f.isEOF());
        assertEquals(3, f.getCount());
    }

    @Test
    void anEmptyFileHasNoRecords() throws IOException {
        RecordFile f = new RecordFile(Files.writeString(dir.resolve("empty.txt"), "").toString());

        assertTrue(f.isEOF());
        assertNull(f.getCurrentRecord());
    }

    // Before the fix, each of these called System.exit(1), which would have
    // ended the test JVM itself.

    @Test
    void aMissingFileHasNoRecords() {
        RecordFile f = new RecordFile(dir.resolve("missing.txt").toString());

        assertTrue(f.isEOF());
        assertNull(f.getCurrentRecord());
    }

    @Test
    void aDirectoryHasNoRecords() {
        RecordFile f = new RecordFile(dir.toString());

        assertTrue(f.isEOF());
        assertNull(f.getCurrentRecord());
    }
}
