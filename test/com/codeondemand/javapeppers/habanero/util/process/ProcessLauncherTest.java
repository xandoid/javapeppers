package com.codeondemand.javapeppers.habanero.util.process;

import com.codeondemand.javapeppers.testsupport.ClasspathProperties;
import com.codeondemand.javapeppers.testsupport.LogCapture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The habanero ProcessLauncher loads its settings from a classpath XML
 * properties file, starts a Process on its own thread, and listens for it to
 * finish (logging the elapsed time).
 */
class ProcessLauncherTest {

    /** Logger name used by habanero.util.process.ProcessLauncher. */
    private static final String LOGGER = "ProcessLauncher";

    /** A launcher that creates a given Process and records when it finishes. */
    static class TestLauncher extends ProcessLauncher {
        private final Process toCreate;
        volatile Object argSeen;
        volatile Process finishedProcess;
        volatile Object finishedResult;
        final CountDownLatch finished = new CountDownLatch(1);

        TestLauncher(Process toCreate) {
            this.toCreate = toCreate;
        }

        @Override
        protected Process createProcess(Object arg) {
            argSeen = arg;
            return toCreate;
        }

        @Override
        public synchronized void processFinished(Process process, Object result) {
            super.processFinished(process, result);
            finishedProcess = process;
            finishedResult = result;
            finished.countDown();
        }
    }

    private final InputStream originalIn = System.in;

    @AfterEach
    void restoreGlobals() {
        System.setIn(originalIn);
        System.clearProperty("process.property.file");
    }

    @Test
    void startProcessRunsTheCreatedProcessAndHearsWhenItFinishes() throws InterruptedException {
        ProcessTest.ReportingProcess process = new ProcessTest.ReportingProcess("done");
        TestLauncher launcher = new TestLauncher(process);

        assertTrue(launcher.startProcess("the-arg"));

        assertTrue(launcher.finished.await(5, TimeUnit.SECONDS), "launcher was never told the process finished");
        assertEquals("the-arg", launcher.argSeen);
        assertSame(process, launcher.finishedProcess);
        assertEquals("done", launcher.finishedResult);
    }

    @Test
    void finishingLogsTheTotalProcessTime() throws InterruptedException {
        try (LogCapture log = LogCapture.of(LOGGER)) {
            TestLauncher launcher = new TestLauncher(new ProcessTest.ReportingProcess(null));
            launcher.startProcess(null);
            launcher.finished.await(5, TimeUnit.SECONDS);

            assertTrue(log.messages().stream().anyMatch(m -> m.startsWith("Total process time:")),
                    "messages: " + log.messages());
        }
    }

    @Test
    void startProcessFailsWhenNoProcessIsCreated() {
        assertFalse(new TestLauncher(null).startProcess(null));
    }

    @Test
    void initializeLoadsTheNamedPropertiesFile() {
        try (ClasspathProperties file = ClasspathProperties.write("some.key", "some value")) {
            TestLauncher launcher = new TestLauncher(null);

            assertTrue(launcher.initialize(file.name()));
            assertEquals("some value", launcher.properties.getProperty("some.key"));
        }
    }

    @Test
    void initializeFallsBackToTheProcessPropertyFileSystemProperty() {
        try (ClasspathProperties file = ClasspathProperties.write("some.key", "from system property")) {
            System.setProperty("process.property.file", file.name());
            TestLauncher launcher = new TestLauncher(null);

            assertTrue(launcher.initialize(null));
            assertEquals("from system property", launcher.properties.getProperty("some.key"));
        }
    }

    @Test
    void initializeFailsWhenThePropertiesFileIsMissing() {
        TestLauncher launcher = new TestLauncher(null);

        assertFalse(launcher.initialize("no-such-file-" + System.nanoTime() + ".xml"));
        assertNull(launcher.properties);
    }

    @Test
    void credentialsComeFromThePropertiesWhenNeedUidPwdIsSet() {
        try (ClasspathProperties file = ClasspathProperties.write(
                "needUIDPWD", "true", "uid", "alice", "pwd", "secret")) {
            TestLauncher launcher = new TestLauncher(null);

            assertTrue(launcher.initialize(file.name()));
            assertEquals("alice", launcher.uid);
            assertEquals("secret", launcher.pwd);
        }
    }

    @Test
    void credentialsAreNotLoadedWithoutNeedUidPwd() {
        try (ClasspathProperties file = ClasspathProperties.write("uid", "alice", "pwd", "secret")) {
            TestLauncher launcher = new TestLauncher(null);

            assertTrue(launcher.initialize(file.name()));
            assertNull(launcher.uid);
            assertNull(launcher.pwd);
        }
    }

    @Disabled("Bug: when needUIDPWD is set and the properties have no uid, initialize() "
            + "prompts for one but throws the answer away (MiscUtil.getUID's result "
            + "is never assigned), so uid stays null.")
    @Test
    void aPromptedUidIsKept() {
        System.setIn(new ByteArrayInputStream("bob\n".getBytes(StandardCharsets.UTF_8)));
        try (ClasspathProperties file = ClasspathProperties.write("needUIDPWD", "true", "pwd", "secret")) {
            TestLauncher launcher = new TestLauncher(null);

            assertTrue(launcher.initialize(file.name()));
            assertEquals("bob", launcher.uid);
        }
    }

    @Disabled("Bug: the logged elapsed time is wrong in every range. Under a minute it "
            + "divides whole seconds by 100 with integer division (so 30 s logs \"0.0 "
            + "seconds\"); under an hour it divides by an hour's milliseconds but says "
            + "\"minutes\" (5 min logs \"0 minutes\"); beyond that it computes minutes but "
            + "says \"hours\" (2 h logs \"120.0 hours\").")
    @Test
    void theLoggedProcessTimeMatchesTheElapsedTime() {
        assertEquals(30.0, loggedTime(30_000L, "seconds"), 0.5);
        assertEquals(5.0, loggedTime(5 * 60_000L, "minutes"), 0.1);
        assertEquals(2.0, loggedTime(2 * 3_600_000L, "hours"), 0.01);
    }

    /** Runs processFinished as if the launcher started {@code elapsedMillis} ago; returns the logged number. */
    private static double loggedTime(long elapsedMillis, String unit) {
        try (LogCapture log = LogCapture.of(LOGGER)) {
            TestLauncher launcher = new TestLauncher(null);
            launcher.startTime = System.currentTimeMillis() - elapsedMillis;
            launcher.processFinished(null, null);

            String message = log.messages().get(0);
            java.util.regex.Matcher m = java.util.regex.Pattern
                    .compile("Total process time: ([0-9.]+) " + unit).matcher(message);
            assertTrue(m.find(), "unexpected message: " + message);
            return Double.parseDouble(m.group(1));
        }
    }
}
