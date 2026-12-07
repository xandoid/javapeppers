package io.github.xandoid.javapeppers.aleppo.observer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** FileOutput, the observer that writes flow events to a file. */
class FileOutputTest {

    @TempDir
    Path dir;

    private FileOutput observer(String... params) {
        FileOutput out = new FileOutput();
        out.initialize(params(params));
        return out;
    }

    private static void events(FileOutput out, int count) {
        for (int i = 1; i <= count; i++) {
            out.flowEvent(null, "event " + i);
        }
    }

    private List<String> lines(String name) throws Exception {
        return Files.readAllLines(dir.resolve(name));
    }

    @Test
    void writesEachEventOnALineAndResetStartsOver() throws Exception {
        FileOutput out = observer("file", dir.resolve("events.txt").toString());

        events(out, 2);
        assertEquals(List.of("event 1", "event 2"), lines("events.txt"));

        out.reset();
        assertEquals(List.of(), lines("events.txt"), "reset() starts the file over");
    }

    @Test
    void maxRowsMovesOnToNumberedFilesWithoutLosingEvents() throws Exception {
        // It used to start the same file over, so 5 events with max_rows=2 left
        // only the last one.
        FileOutput out = observer("file", dir.resolve("events.txt").toString(), "max_rows", "2");

        events(out, 5); // each event is flushed as it is written

        assertEquals(List.of("event 1", "event 2"), lines("events.txt"));
        assertEquals(List.of("event 3", "event 4"), lines("events-1.txt"));
        assertEquals(List.of("event 5"), lines("events-2.txt"));
    }

    @Test
    void inAppendModeMaxRowsKeepsOneFile() throws Exception {
        FileOutput out = observer("file", dir.resolve("events.txt").toString(), "max_rows", "2", "append", "true");

        events(out, 5);

        assertEquals(List.of("event 1", "event 2", "event 3", "event 4", "event 5"), lines("events.txt"));
    }

    @Test
    void noFileIsAFailedSetupNotACrash() {
        FileOutput out = new FileOutput();
        out.initialize(params());

        assertFalse(out.initialize((String) null, false));
        assertFalse(out.initialize("  ", false));
        assertDoesNotThrow(() -> out.flowEvent(null, "event"));
    }
}
