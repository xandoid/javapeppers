package io.github.xandoid.javapeppers.habanero.util.loader;

import io.github.xandoid.javapeppers.testsupport.ClasspathProperties;
import io.github.xandoid.javapeppers.testsupport.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * RecordLoadLauncher queues the files in a load directory, creates a
 * RecordLoader for them, and listens for the loader's record count.
 * <p>
 * Note: RecordLoader itself is a skeleton (initialize and run do nothing),
 * and the launcher never starts it, so these tests cover the launcher's
 * setup and its reaction to a loader finishing.
 */
class RecordLoadLauncherTest {

    @TempDir
    Path loadDir;

    /**
     * A RecordLoader that can be told to report a result, since the real one
     * never reports on its own (see class comment).
     */
    static class ReportingLoader extends RecordLoader {
        void report(Object result) {
            fireProcessFinished(result);
        }
    }

    /** A launcher that creates a ReportingLoader and keeps it. */
    static class TestLauncher extends RecordLoadLauncher {
        ReportingLoader created;

        @Override
        protected RecordLoader createLoader() {
            created = new ReportingLoader();
            return created;
        }
    }

    @AfterEach
    void clearSystemProperty() {
        System.clearProperty("loader.property.file");
    }

    /** Initializes with the uid/pwd as arguments, so there's no console prompt. */
    private TestLauncher initialized() {
        try (ClasspathProperties file = ClasspathProperties.write("loader.loaddir", loadDir.toString())) {
            System.setProperty("loader.property.file", file.name());
            TestLauncher launcher = new TestLauncher();
            launcher.initialize(new String[]{"uid", "pwd"});
            return launcher;
        }
    }

    @Test
    void queuesEveryFileInTheLoadDirectory() throws IOException {
        Files.writeString(loadDir.resolve("a.txt"), "first line of a\nsecond\n");
        Files.writeString(loadDir.resolve("b.txt"), "first line of b\n");

        TestLauncher launcher = initialized();

        Set<String> queued = launcher.fileq.stream().map(RecordFile::getFilename).collect(Collectors.toSet());
        assertEquals(Set.of(loadDir.resolve("a.txt").toString(), loadDir.resolve("b.txt").toString()), queued);
    }

    @Test
    void eachQueuedFileIsOpenedAtItsFirstRecord() throws IOException {
        Files.writeString(loadDir.resolve("a.txt"), "first line of a\nsecond\n");

        RecordFile file = initialized().fileq.getFirst();

        assertEquals("first line of a", file.getCurrentRecord());
    }

    @Test
    void theLauncherListensToTheLoaderItCreates() throws IOException {
        Files.writeString(loadDir.resolve("a.txt"), "x\n");
        TestLauncher launcher = initialized();
        assertNotNull(launcher.created);

        try (LogCapture log = LogCapture.of("RecordLoadLauncher")) {
            // Report the way a real loader would: with a record count.
            launcher.created.report(1234L);

            assertTrue(log.messages().contains("Total records processed: 1234"), "messages: " + log.messages());
        }
    }
}
