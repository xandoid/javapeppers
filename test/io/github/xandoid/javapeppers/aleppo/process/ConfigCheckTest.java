package io.github.xandoid.javapeppers.aleppo.process;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** ConfigurationLoader.check reports every problem and sets nothing up. */
class ConfigCheckTest {

    private static final String PKG = "io.github.xandoid.javapeppers.aleppo.";

    @TempDir
    Path dir;

    private String flow(String reader, String process, String destination) {
        return "<dataflow><connector class=\"" + PKG + "connector.RecordConnector\">"
                + "<source class=\"" + PKG + "source.RecordSource\">" + reader + "</source>"
                + process
                + (destination == null ? "" : "<destination>" + destination + "</destination>")
                + "</connector></dataflow>";
    }

    private String reader() {
        return "<reader class=\"" + PKG + "reader.FileSourceReader\" file=\"" + dir.resolve("in.csv") + "\"/>";
    }

    private String writer(String attributes) {
        return "<writer class=\"" + PKG + "writer.FileRecordWriter\" " + attributes + "/>";
    }

    private static String messages(List<ConfigurationLoader.Problem> problems) {
        return String.join("\n", problems.stream().map(ConfigurationLoader.Problem::message).toList());
    }

    @Test
    void aGoodConfigHasNoProblemsAndNothingIsSetUp() throws Exception {
        Path out = Files.writeString(dir.resolve("out.csv"), "keep me\n");

        List<ConfigurationLoader.Problem> problems = ConfigurationLoader.check(
                flow(reader(), "", writer("file=\"" + out + "\"")));

        assertEquals(List.of(), problems);
        assertEquals("keep me\n", Files.readString(out), "the writer was never set up, so its file wasn't emptied");
        // The input file doesn't exist: only setting up would find that.
    }

    @Test
    void everyProblemIsReportedWithItsElement() {
        String reader = "<reader class=\"" + PKG + "reader.FileSourceReader\" fiel=\"in.csv\"/>";
        String steps = "<process><filter class=\"" + PKG + "filter.FieldFilter\"/>"
                + "<filter class=\"com.example.NoSuchFilter\"/></process>";
        String w = writer("file=\"out.csv\" append=\"yes\"");

        List<ConfigurationLoader.Problem> problems = ConfigurationLoader.check(flow(reader, steps, w));

        assertEquals(3, problems.size(), messages(problems));
        assertEquals(List.of(0, 0, 0), problems.get(0).path());
        assertTrue(problems.get(0).message().contains("FileSourceReader has no setting 'fiel' (did you mean 'file'?)"));
        assertEquals(List.of(0, 1, 1), problems.get(1).path());
        assertTrue(problems.get(1).message().contains("class com.example.NoSuchFilter was not found"));
        assertEquals(List.of(0, 2, 0), problems.get(2).path());
        assertTrue(problems.get(2).message().contains("FileRecordWriter's 'append' must be true or false, not 'yes'"));
    }

    @Test
    void schemaProblemsHaveTheirElementToo() {
        String config = flow(reader(), "", writer("file=\"out.csv\"")).replace(
                "<connector class=\"" + PKG + "connector.RecordConnector\">", "<connector minrows=\"ten\">");

        List<ConfigurationLoader.Problem> problems = ConfigurationLoader.check(config);

        assertTrue(problems.stream().allMatch(p -> List.of(0).equals(p.path())), messages(problems));
        assertTrue(messages(problems).contains("'class' must appear on element 'connector'"), messages(problems));
        assertTrue(messages(problems).contains("minrows must be a whole number"), messages(problems));
    }

    @Test
    void anUnknownElementIsReportedButWhatIsInsideItIsnt() {
        String config = flow(reader(), "<proces><filter class=\"nope\"/></proces>", writer("file=\"out.csv\""));

        List<ConfigurationLoader.Problem> problems = ConfigurationLoader.check(config);

        assertTrue(problems.stream().anyMatch(p -> List.of(0, 1).equals(p.path())
                && p.message().contains("<proces> at dataflow/connector isn't a known element (did you mean <process>?)")),
                messages(problems));
        assertTrue(problems.stream().noneMatch(p -> p.message().contains("nope was not found")), messages(problems));
    }

    @Test
    void missingWritersAndDestinationsAreReported() {
        assertTrue(messages(ConfigurationLoader.check(flow(reader(), "", "")))
                .contains("<destination> at dataflow/connector has no <writer>"));
        assertTrue(messages(ConfigurationLoader.check(flow(reader(), "", null)))
                .contains("<connector> at dataflow has no <destination>"));
    }

    @Test
    void textThatIsntXmlIsReportedWithItsLine() {
        List<ConfigurationLoader.Problem> problems = ConfigurationLoader.check("<dataflow>\n<connector>\n</dataflow>");

        assertEquals(1, problems.size());
        assertNull(problems.get(0).path());
        assertTrue(problems.get(0).message().startsWith("line 3: "), problems.get(0).message());
    }

    @Test
    void theRootMustBeADataflow() {
        assertEquals(List.of(new ConfigurationLoader.Problem(List.of(), "the root element must be <dataflow>, not <flow>")),
                ConfigurationLoader.check("<flow/>"));
    }

    @Test
    void anUnresolvedSecretReferenceIsAProblem() {
        String w = "<writer class=\"" + PKG + "writer.HttpWriter\" url=\"${env:CONFIG_CHECK_TEST_UNSET}\"/>";

        List<ConfigurationLoader.Problem> problems = ConfigurationLoader.check(flow(reader(), "", w));

        assertEquals(1, problems.size(), messages(problems));
        assertEquals(List.of(0, 1, 0), problems.get(0).path());
        assertTrue(problems.get(0).message().contains("CONFIG_CHECK_TEST_UNSET"), problems.get(0).message());
    }
}
