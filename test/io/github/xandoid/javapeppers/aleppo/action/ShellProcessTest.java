package io.github.xandoid.javapeppers.aleppo.action;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * ShellProcess runs a command for each record and adds its output. These
 * tests use standard Unix commands, so they are skipped on Windows. A command
 * can hang the process, so every test has a timeout.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ShellProcessTest {

    @BeforeAll
    static void unixOnly() {
        assumeTrue(File.separatorChar == '/', "uses Unix commands");
    }

    private static ShellProcess shell(String... params) {
        ShellProcess p = new ShellProcess();
        p.initialize(params(params));
        return p;
    }

    @Test
    void addsTheCommandsOutputToTheRecord() {
        RecordCapsule out = shell("command", "echo", "args", "hello|world").processRecord(record("N", 1));

        assertEquals("hello world\n", field(out, "echo:output"));
    }

    @Test
    void writesTheOutputFieldToTheCommandsStandardInput() {
        RecordCapsule out = shell("command", "cat", "outputField", "BODY").processRecord(record("BODY", "piped in"));

        assertEquals("piped in\n", field(out, "cat:output"));
    }

    @Test
    void aFailingCommandDropsTheRecord() {
        assertNull(shell("command", "false").processRecord(record("N", 1)));
    }

    @Test
    void exitCodeNoneKeepsTheRecordWhateverTheExitCode() {
        assertNotNull(shell("command", "false", "exit_code.none", "true").processRecord(record("N", 1)));
    }

    @Test
    void aCommandWithLotsOfOutputDoesNotHang() {
        RecordCapsule out = shell("command", "seq", "args", "1|50000").processRecord(record("N", 1));

        assertEquals(50_000, ((String) field(out, "seq:output")).lines().count());
    }
}
