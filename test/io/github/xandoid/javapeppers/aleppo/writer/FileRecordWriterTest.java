package io.github.xandoid.javapeppers.aleppo.writer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.LocalDate;
import java.util.List;
import java.util.Properties;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class FileRecordWriterTest {

    @TempDir
    Path dir;

    /**
     * A writer for {@code file} with the given parameters. Properties must be
     * set before initialize(): file names are mapped through them.
     */
    private static FileRecordWriter writer(String file, boolean append, Properties props, String... params) {
        FileRecordWriter w = new FileRecordWriter();
        w.setPmap(params(params));
        w.setProperties(props);
        w.initialize(file, append);
        return w;
    }

    private static FileRecordWriter writer(Path file, String... params) {
        return writer(file.toString(), false, new Properties(), params);
    }

    @Test
    void writesEachRecordTrimmedOnItsOwnLine() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out);

        assertTrue(w.write("  a|1  "));
        assertTrue(w.write("b|2\n"));
        assertTrue(w.close());

        assertEquals(List.of("a|1", "b|2"), Files.readAllLines(out));
    }

    @Test
    void trimFalseWritesRecordsExactly() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out, "trim", "false");

        assertTrue(w.write("  a|1  "));
        assertTrue(w.write("x\t\t"));
        assertTrue(w.write("crlf\r\n"));
        assertTrue(w.write("lf\n"));
        assertTrue(w.close());

        assertEquals("  a|1  \nx\t\t\ncrlf\r\nlf\n", Files.readString(out));
    }

    @Test
    void trimFalseKeepsFieldValuesExactlyInFieldDelimMode() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out, "field", "NAME|AGE", "field_delim", "|", "trim", "false");

        w.write(record("NAME", " alice ", "AGE", 30));
        w.close();

        assertEquals(List.of(" alice |30"), Files.readAllLines(out));
    }

    @Test
    void nullAndEmptyRecordsAreSkipped() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out);

        w.write(null);
        w.write("");
        w.write("x");
        w.close();

        assertEquals(List.of("x"), Files.readAllLines(out));
    }

    @Test
    void appendKeepsWhatIsAlreadyThere() throws IOException {
        Path out = Files.writeString(dir.resolve("out.txt"), "old\n");
        FileRecordWriter w = writer(out.toString(), true, new Properties());

        w.write("new");
        w.close();

        assertEquals(List.of("old", "new"), Files.readAllLines(out));
    }

    @Test
    void withoutAppendTheFileIsReplaced() throws IOException {
        Path out = Files.writeString(dir.resolve("out.txt"), "old\n");
        FileRecordWriter w = writer(out);

        w.write("new");
        w.close();

        assertEquals(List.of("new"), Files.readAllLines(out));
    }

    @Test
    void fieldWritesJustThatFieldOfEachRecord() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out, "field", "NAME");

        w.write(record("NAME", "alice", "AGE", 30));
        w.write(record("AGE", 41)); // no NAME: nothing written
        w.close();

        assertEquals(List.of("alice"), Files.readAllLines(out));
    }

    @Test
    void doTSFalseWritesNoTimestamp() throws IOException {
        // Any doTS value used to turn timestamps on, false included.
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out, "field", "NAME", "doTS", "false");

        w.write(record("NAME", "alice"));
        w.close();

        assertEquals(List.of("alice"), Files.readAllLines(out));
    }

    @Test
    void doTSTrueStartsEachValueWithATimestamp() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out, "field", "NAME", "doTS", "true");

        w.write(record("NAME", "alice"));
        w.close();

        assertTrue(Files.readAllLines(out).get(0).matches("\\d{8}_\\d{6}\\|alice"), Files.readString(out));
    }

    @Test
    void fieldDelimWritesSeveralFields() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out, "field", "NAME|AGE", "field_delim", "|");

        w.write(record("NAME", " alice ", "AGE", 30));
        w.close();

        assertEquals(List.of("alice|30"), Files.readAllLines(out));
    }

    @Test
    void fieldDelimWritesAMissingFieldAsEmpty() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out, "field", "NAME|AGE", "field_delim", "|");

        w.write(record("NAME", "alice"));
        w.close();

        assertEquals(List.of("alice|"), Files.readAllLines(out));
    }

    @Test
    void outputFileNameFieldSwitchesFiles() throws IOException {
        FileRecordWriter w = writer(dir.resolve("first.txt"), "field", "V", "path", dir + "/");

        w.write(record("V", "one"));
        w.write(record("V", "two", "output_file_name", "second.txt"));
        w.close();

        assertEquals(List.of("one"), Files.readAllLines(dir.resolve("first.txt")));
        assertEquals(List.of("two"), Files.readAllLines(dir.resolve("second.txt")));
    }

    @Test
    void dtInTheFileNameBecomesTodaysDate() throws IOException {
        FileRecordWriter w = writer(dir.resolve("out-%DT%.txt"));
        w.write("x");
        w.close();

        assertTrue(Files.exists(dir.resolve("out-" + LocalDate.now() + ".txt")));
    }

    @Test
    void percentTokensInTheFileNameComeFromTheProperties() throws IOException {
        Properties props = new Properties();
        props.setProperty("region", "west");
        FileRecordWriter w = writer(dir + "/out-%region%.txt", false, props);
        w.write("x");
        w.close();

        assertTrue(Files.exists(dir.resolve("out-west.txt")));
    }

    @Test
    void chmodSetsThePermissions() throws IOException {
        assumeTrue(FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
        Path out = dir.resolve("out.txt");

        writer(out, "chmod", "640").close();

        assertEquals("rw-r-----", PosixFilePermissions.toString(Files.getPosixFilePermissions(out)));
    }

    @Test
    void binaryModeWritesAByteArrayField() throws IOException {
        Path out = dir.resolve("out.bin");
        FileRecordWriter w = writer(out, "isBinary", "true", "field", "DATA");

        w.write(record("DATA", new byte[]{1, 2, 3}));

        assertArrayEquals(new byte[]{1, 2, 3}, Files.readAllBytes(out));
    }

    // ---- max_rows -----------------------------------------------------------------

    private static List<String> lines(Path p) throws IOException {
        return Files.exists(p) ? Files.readAllLines(p) : List.of();
    }

    @Test
    void maxRowsStartsNumberedFilesAndKeepsEveryRow() throws IOException {
        FileRecordWriter w = writer(dir.resolve("out.txt"), "max_rows", "2");

        for (int i = 1; i <= 5; i++) {
            w.write("row" + i);
        }
        w.close();

        assertEquals(List.of("row1", "row2"), lines(dir.resolve("out.txt")));
        assertEquals(List.of("row3", "row4"), lines(dir.resolve("out-1.txt")));
        assertEquals(List.of("row5"), lines(dir.resolve("out-2.txt")));
    }

    @Test
    void maxRowsWithAppendKeepsAddingToTheSameFile() throws IOException {
        FileRecordWriter w = writer(dir.resolve("out.txt").toString(), true, new Properties(), "max_rows", "2");

        for (int i = 1; i <= 5; i++) {
            w.write("row" + i);
        }
        w.close();

        assertEquals(List.of("row1", "row2", "row3", "row4", "row5"), lines(dir.resolve("out.txt")));
    }

    @Test
    void resetStillStartsTheFileOver() throws IOException {
        Path out = dir.resolve("out.txt");
        FileRecordWriter w = writer(out);
        w.write("before");

        w.reset();
        w.write("after");
        w.close();

        assertEquals(List.of("after"), lines(out));
    }
}
