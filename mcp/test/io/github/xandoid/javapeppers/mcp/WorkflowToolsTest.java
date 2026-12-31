package io.github.xandoid.javapeppers.mcp;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowToolsTest {

    private static final WorkflowTools TOOLS = new WorkflowTools(List.of());

    private static String example() {
        return WorkflowTools.resource("/examples/" + WorkflowTools.EXAMPLE);
    }

    private static void assertClean(String workflow) {
        WorkflowTools.Answer answer = TOOLS.checkWorkflow(workflow);
        assertTrue(answer.text().startsWith("No problems found."), answer.text());
        assertFalse(answer.error());
    }

    @Test
    void theFullListStartsWithTheGuideAndTheExample() {
        String text = TOOLS.listComponents(null).text();

        assertTrue(text.startsWith("A javapeppers workflow"), text);
        assertTrue(text.contains("<dataflow"), text);
        assertTrue(text.contains("## writer"), text);
        assertTrue(text.contains("aleppo.writer.FileRecordWriter`"), text);
    }

    @Test
    void oneElementsListHasOnlyItsComponents() {
        String text = TOOLS.listComponents("reader").text();

        assertTrue(text.contains("FileSourceReader"), text);
        assertFalse(text.contains("FileRecordWriter"), text);
        assertFalse(text.contains("<dataflow"), text);
    }

    @Test
    void anUnknownElementIsAnErrorThatNamesTheRealOnes() {
        WorkflowTools.Answer answer = TOOLS.listComponents("wirter");

        assertTrue(answer.error());
        assertTrue(answer.text().contains("writer"), answer.text());
    }

    @Test
    void aComponentIsFoundByShortFullAndOldName() {
        for (String name : List.of("HttpWriter", "io.github.xandoid.javapeppers.aleppo.writer.HttpWriter",
                "com.codeondemand.javapeppers.aleppo.writer.HttpWriter")) {
            WorkflowTools.Answer answer = TOOLS.describeComponent(name);
            assertFalse(answer.error(), name);
            assertTrue(answer.text().contains("\"name\": \"url\""), answer.text());
        }
        assertTrue(TOOLS.describeComponent("NoSuchWriter").error());
        assertTrue(TOOLS.describeComponent(null).error());
    }

    @Test
    void theExampleChecksClean() {
        assertClean(example());
    }

    @Test
    void everyProblemIsReportedAtOnce() {
        String text = TOOLS.checkWorkflow(example()
                .replace("file=\"target/orders.jsonl\"", "flie=\"target/orders.jsonl\"")
                .replace("delimiter=", "delimitre=")).text();

        assertTrue(text.contains("flie"), text);
        assertTrue(text.contains("delimitre"), text);
    }

    @Test
    void brokenXmlIsAProblemNotAFailure() {
        WorkflowTools.Answer answer = TOOLS.checkWorkflow("<dataflow><connector></dataflow>");

        assertFalse(answer.error());
        assertTrue(answer.text().contains("can't be read"), answer.text());
        assertTrue(TOOLS.checkWorkflow(" ").error());
    }

    @Test
    void checkingOpensAndCreatesNothing(@TempDir Path dir) {
        Path out = dir.resolve("out.jsonl");

        assertClean(example().replace("target/orders.jsonl", out.toString()));

        assertFalse(Files.exists(out));
    }

    @Test
    void aReferenceIsListedButNeverLookedUp() {
        String text = TOOLS.checkWorkflow(example()
                .replace("target/orders.jsonl", "${env:JAVAPEPPERS_NO_SUCH_VARIABLE}")).text();

        assertTrue(text.startsWith("No problems found."), text);
        assertTrue(text.contains("- ${env:JAVAPEPPERS_NO_SUCH_VARIABLE}"), text);
    }

    @Test
    void aReferenceIsAcceptedForAnyTypeOfSetting() {
        assertClean(example().replace("<connector ", "<connector minrows=\"${env:N}\" doheader=\"${env:H}\" "));
        String writer = "<writer class=\"io.github.xandoid.javapeppers.aleppo.writer.HttpWriter\""
                + " url=\"https://example.com/${env:U}\" method=\"${env:M}\" retries=\"${env:R}\"/>";
        assertClean(example().replaceAll("<writer [^>]*/>", java.util.regex.Matcher.quoteReplacement(writer)));
    }

    @Test
    void aClassNamedByAReferenceDoesNotRevealItsValue(@TempDir Path dir) throws IOException {
        Path secret = Files.writeString(dir.resolve("secret"), "hunter2");
        String text = TOOLS.checkWorkflow(example().replaceAll("class=\"[^\"]*FileRecordWriter\"",
                java.util.regex.Matcher.quoteReplacement("class=\"${file:" + secret + "}\""))).text();

        assertTrue(text.contains("not a reference"), text);
        assertFalse(text.contains("hunter2"), text);
    }

    @Test
    void aClassOutsideTheCatalogIsNeverCreated() {
        String text = TOOLS.checkWorkflow(example().replaceAll("class=\"[^\"]*FileRecordWriter\"",
                "class=\"" + Trap.class.getName().replace("$", "\\$") + "\"")).text();

        assertTrue(text.contains("isn't a known component"), text);
        assertEquals(0, Trap.created);
    }

    /** Stands for any class on the class path that does something when created. */
    public static class Trap {
        static int created = 0;

        public Trap() {
            created++;
        }
    }

    @Test
    void theRightPackageIsSuggested() {
        String text = TOOLS.checkWorkflow(example()
                .replace("io.github.xandoid.javapeppers.aleppo.writer.FileRecordWriter", "FileRecordWriter")).text();

        assertTrue(text.contains("did you mean io.github.xandoid.javapeppers.aleppo.writer.FileRecordWriter"), text);
    }
}
