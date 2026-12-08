package io.github.xandoid.javapeppers.aleppo.process;

import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.testsupport.LogCapture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mistakes in a dataflow config are rejected with an error that says what is
 * wrong, instead of crashing the loader or being silently ignored.
 */
class ConfigurationErrorsTest {

    private static final String PKG = "io.github.xandoid.javapeppers.aleppo.";

    @TempDir
    Path dir;

    private String reader;
    private String builder;

    @BeforeEach
    void inputFile() throws Exception {
        Path in = Files.writeString(dir.resolve("in.csv"), "a,1\nb,2\n");
        reader = "<reader class=\"" + PKG + "reader.FileSourceReader\" file=\"" + in + "\"/>"
                + "<parser class=\"" + PKG + "parser.DelimiterParser\" delimiter=\",\"/>";
        builder = "<builder class=\"" + PKG + "builder.CsvBuilder\"/>";
    }

    private String fileWriter(String attributes) {
        return "<writer class=\"" + PKG + "writer.FileRecordWriter\" " + attributes + "/>";
    }

    private String out() {
        return "file=\"" + dir.resolve("out.csv") + "\"";
    }

    private static String flow(String source, String process, String destination) {
        return "<dataflow><connector class=\"" + PKG + "connector.RecordConnector\">"
                + "<source class=\"" + PKG + "source.RecordSource\">" + source + "</source>"
                + process
                + (destination == null ? "" : "<destination>" + destination + "</destination>")
                + "</connector></dataflow>";
    }

    /** Loads the config, expecting it to be rejected, and returns the errors logged. */
    private static String rejected(String config) {
        try (LogCapture log = LogCapture.of("ConfigurationLoader")) {
            assertNull(new ConfigurationLoader().initializeWithString(config), "the config should be rejected");
            return String.join("\n", log.errors());
        }
    }

    private static void assertMentions(String errors, String... parts) {
        for (String part : parts) {
            assertTrue(errors.contains(part), "expected \"" + part + "\" in:\n" + errors);
        }
    }

    // ---- elements ---------------------------------------------------------------------

    @Test
    void aMisspelledElementIsRejectedWithASuggestion() {
        String errors = rejected(flow(reader, "", builder + "<wirter class=\"" + PKG + "writer.FileRecordWriter\" " + out() + "/>"));

        assertMentions(errors, "<wirter>", "dataflow/connector/destination", "did you mean <writer>?");
    }

    @Test
    void suggestionsDoNotDependOnSetOrder() {
        // "wirter" (swapped letters) and "filter" were once equally close to
        // "writer", and the suggestion depended on hash order. It must be <writer>.
        for (String typo : new String[]{"wirter", "writr", "wrtier"}) {
            String errors = rejected(flow(reader, "", builder + "<" + typo + " class=\"" + PKG + "writer.FileRecordWriter\" " + out() + "/>"));
            assertMentions(errors, "<" + typo + ">", "did you mean <writer>?");
        }
        assertMentions(rejected(flow(reader, "<process><tranform class=\"x\"/></process>", builder + fileWriter(out()))),
                "did you mean <transform>?");
    }

    @Test
    void aMisspelledProcessStepIsRejectedInsteadOfSkipped() {
        String process = "<process><filtr class=\"" + PKG + "filter.BlockingFilter\"/></process>";

        String errors = rejected(flow(reader, process, builder + fileWriter(out())));

        assertMentions(errors, "<filtr>", "did you mean <filter>?");
    }

    @Test
    void aDestinationWithoutAWriterIsRejected() {
        assertMentions(rejected(flow(reader, "", builder)), "<destination>", "has no <writer>");
    }

    @Test
    void aConnectorWithoutADestinationIsRejected() {
        assertMentions(rejected(flow(reader, "", null)), "<connector>", "has no <destination>");
    }

    // ---- classes ----------------------------------------------------------------------

    @Test
    void anUnknownWriterClassIsRejected() {
        String errors = rejected(flow(reader, "", builder
                + "<writer class=\"" + PKG + "writer.FileRecordWritr\" " + out() + "/>"));

        assertMentions(errors, "<writer>", PKG + "writer.FileRecordWritr", "was not found");
    }

    @Test
    void anUnknownProcessStepClassIsRejected() {
        String process = "<process><action class=\"" + PKG + "action.NoSuchAction\"/></process>";

        assertMentions(rejected(flow(reader, process, builder + fileWriter(out()))), "<action>", "was not found");
    }

    @Test
    void aClassOfTheWrongKindIsRejected() {
        String errors = rejected(flow(reader, "", builder + "<writer class=\"java.lang.String\"/>"));

        assertMentions(errors, "<writer>", "java.lang.String", "is not a DestinationWriter");
    }

    @Test
    void aStepOfTheWrongKindIsRejectedInsteadOfSkipped() {
        String process = "<process><filter class=\"" + PKG + "transform.CaseTransform\"/></process>";

        assertMentions(rejected(flow(reader, process, builder + fileWriter(out()))), "<filter>", "is not a RecordFilter");
    }

    @Test
    void anElementWithoutAClassIsRejected() {
        // The schema catches this before the loader's own check.
        assertMentions(rejected(flow(reader, "", builder + "<writer " + out() + "/>")),
                "<writer> at dataflow/connector/destination", "Attribute 'class' must appear on element 'writer'");
    }

    // ---- settings ---------------------------------------------------------------------

    @Test
    void aFileWriterWithoutAFileIsRejected() {
        String errors = rejected(flow(reader, "", builder + fileWriter("fiel=\"" + dir.resolve("out.csv") + "\"")));

        assertMentions(errors, "FileRecordWriter has no setting 'fiel' (did you mean 'file'?)");
    }

    @Test
    void aFileWriterWithNeitherFileNorFieldIsRejected() {
        assertMentions(rejected(flow(reader, "", builder + fileWriter("append=\"true\""))),
                "FileRecordWriter needs a 'file' or 'field' setting");
    }

    @Test
    void aMisspelledSettingIsRejectedWithASuggestion() {
        String writer = "<writer class=\"" + PKG + "writer.HttpWriter\" ulr=\"http://localhost/x\"/>";

        assertMentions(rejected(flow(reader, "", builder + writer)),
                "<writer> at dataflow/connector/destination: HttpWriter has no setting 'ulr' (did you mean 'url'?)");
    }

    @Test
    void aMissingRequiredSettingIsRejected() {
        String writer = "<writer class=\"" + PKG + "writer.HttpWriter\" method=\"PUT\"/>";

        assertMentions(rejected(flow(reader, "", builder + writer)),
                "HttpWriter needs a 'url' setting (where to send records)");
    }

    @Test
    void anUnknownSettingWithNoNearMatchListsTheSettings() {
        String writer = "<writer class=\"" + PKG + "writer.KafkaWriter\" brokerlist=\"b:9092\" topic=\"t\" "
                + "keyfield=\"K\" msgfield=\"M\" compression=\"gzip\"/>";

        assertMentions(rejected(flow(reader, "", builder + writer)),
                "KafkaWriter has no setting 'compression' (its settings are brokerlist, topic, keyfield, msgfield)");
    }

    @Test
    void aWriterThatTakesNoSettingsRejectsAny() {
        String writer = "<writer class=\"" + PKG + "writer.LogRecordWriter\" level=\"info\"/>";

        assertMentions(rejected(flow(reader, "", builder + writer)), "LogRecordWriter has no setting 'level' (it takes no settings)");
    }

    @Test
    void prefixedSettingsAreAccepted() {
        String writer = "<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://localhost/x\" "
                + "header.X-Api-Key=\"k\" header.X-Trace=\"t\"/>";

        assertNotNull(new ConfigurationLoader().initializeWithString(flow(reader, "", builder + writer)));
    }

    @Test
    void aMisspelledReaderSettingIsRejected() {
        String source = "<reader class=\"" + PKG + "reader.FileSourceReader\" fiel=\"in.csv\"/>"
                + "<parser class=\"" + PKG + "parser.DelimiterParser\" delimiter=\",\"/>";

        assertMentions(rejected(flow(source, "", builder + fileWriter(out()))),
                "<reader> at dataflow/connector/source: FileSourceReader has no setting 'fiel' (did you mean 'file'?)");
    }

    @Test
    void aReaderMissingARequiredSettingIsRejected() {
        String source = "<reader class=\"" + PKG + "reader.XMLDocReader\" file=\"doc.xml\"/>"
                + "<parser class=\"" + PKG + "parser.NullRecordParser\"/>";

        assertMentions(rejected(flow(source, "", builder + fileWriter(out()))),
                "XMLDocReader needs a 'nodename' setting (the element to return from each read)");
    }

    @Test
    void aMisspelledParserSettingIsRejected() {
        String source = reader.replace("delimiter=", "delimeter=");

        assertMentions(rejected(flow(source, "", builder + fileWriter(out()))),
                "<parser> at dataflow/connector/source: DelimiterParser has no setting 'delimeter' (did you mean 'delimiter'?)");
    }

    @Test
    void aMisspelledBuilderSettingIsRejected() {
        String csv = "<builder class=\"" + PKG + "builder.CsvBuilder\" quote_al=\"true\"/>";

        assertMentions(rejected(flow(reader, "", csv + fileWriter(out()))),
                "<builder> at dataflow/connector/destination: CsvBuilder has no setting 'quote_al' (did you mean 'quote_all'?)");
    }

    @Test
    void nullRecordParserUsesItsRecordAndFieldSettings() throws Exception {
        // These settings used to be ignored: the loader didn't pass them on.
        String source = reader.replaceFirst("<parser [^>]*/>",
                "<parser class=\"" + PKG + "parser.NullRecordParser\" field=\"LINE\"/>");
        String json = "<builder class=\"" + PKG + "builder.JsonLinesBuilder\"/>";

        ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(flow(source, "", json + fileWriter(out())));
        assertTrue(new ProcessLauncher().process(connectors));

        assertEquals(List.of("{\"LINE\":\"a,1\"}", "{\"LINE\":\"b,2\"}"), Files.readAllLines(dir.resolve("out.csv")));
    }

    /** Extends a library builder that takes no settings, and reads one of its own without declaring it. */
    public static class CustomBuilder extends io.github.xandoid.javapeppers.aleppo.builder.NullBuilder {
    }

    /** Declares its own settings, so it is checked. */
    public static class DeclaringBuilder extends io.github.xandoid.javapeppers.aleppo.builder.NullBuilder {
        @Override
        public io.github.xandoid.javapeppers.aleppo.common.Settings settings() {
            return io.github.xandoid.javapeppers.aleppo.common.Settings.of(
                    io.github.xandoid.javapeppers.aleppo.common.Settings.optional("style", "how to format"));
        }
    }

    @Test
    void aSubclassFromOutsideTheLibraryIsNotHeldToItsParentsSettings() {
        String custom = "<builder class=\"" + CustomBuilder.class.getName() + "\" style=\"fancy\"/>";

        assertNotNull(new ConfigurationLoader().initializeWithString(flow(reader, "", custom + fileWriter(out()))));
    }

    @Test
    void aSubclassThatDeclaresItsOwnSettingsIsChecked() {
        String declaring = "<builder class=\"" + DeclaringBuilder.class.getName() + "\" styel=\"fancy\"/>";

        assertMentions(rejected(flow(reader, "", declaring + fileWriter(out()))),
                "DeclaringBuilder has no setting 'styel' (did you mean 'style'?)");
    }

    private String step(String element, String cls, String attributes) {
        return "<process><" + element + " class=\"" + PKG + cls + "\" " + attributes + "/></process>";
    }

    @Test
    void aMisspelledProcessStepSettingIsRejected() {
        String process = step("action", "action.RESTProcess", "ulr=\"http://localhost/x\"");

        assertMentions(rejected(flow(reader, process, builder + fileWriter(out()))),
                "<action> at dataflow/connector/process: RESTProcess has no setting 'ulr' (did you mean 'url'?)");
    }

    @Test
    void aProcessStepMissingARequiredSettingIsRejected() {
        String process = step("transform", "transform.SanitizeTransform", "field=\"FIELD1\"");

        assertMentions(rejected(flow(reader, process, builder + fileWriter(out()))),
                "SanitizeTransform needs a 'type' setting (the kind of data to generate)");
    }

    @Test
    void aFilterSettingWithNoNearMatchListsTheSettings() {
        String process = step("filter", "filter.FieldFilter", "field=\"FIELD1\" values=\"a\" match=\"exact\"");

        assertMentions(rejected(flow(reader, process, builder + fileWriter(out()))),
                "FieldFilter has no setting 'match' (its settings are field, values, delim)");
    }

    @Test
    void anAleppoProcessAcceptsItsRunnablesSettings() {
        // AleppoProcess hands all its attributes to its runnable, so it isn't checked.
        String process = step("action", "action.AleppoProcess", "runnable=\"" + PKG + "action.NullRunnable\" anything=\"x\"");

        assertNotNull(new ConfigurationLoader().initializeWithString(flow(reader, process, builder + fileWriter(out()))));
    }

    @Test
    void aMisspelledConnectorSettingIsRejected() {
        String config = flow(reader, "", builder + fileWriter(out())).replace(
                "connector.RecordConnector\">", "connector.RecordConnector\" minrow=\"3\">");

        assertMentions(rejected(config),
                "<connector> at dataflow: RecordConnector has no setting 'minrow' (did you mean 'minrows'?)");
    }

    @Test
    void aMisspelledSourceSettingIsRejected() {
        String config = flow(reader, "", builder + fileWriter(out())).replace(
                "source.RecordSource\">", "source.RecordSource\" fil=\"x.csv\">");

        assertMentions(rejected(config), "RecordSource has no setting 'fil' (did you mean 'file'?)");
    }

    @Test
    void aMisspelledObserverSettingIsRejected() {
        String config = flow(reader, "<observers><observer class=\"" + PKG + "observer.FileOutput\" fiel=\"events.txt\"/></observers>",
                builder + fileWriter(out()));

        assertMentions(rejected(config),
                "<observer> at dataflow/connector/observers: FileOutput has no setting 'fiel' (did you mean 'file'?)");
    }

    @Test
    void anAggregatorTakesNoSettings() {
        String config = "<dataflow><connector class=\"" + PKG + "connector.RecordConnector\">"
                + "<aggregator class=\"" + PKG + "source.AggregateSource\" mode=\"join\">"
                + "<source class=\"" + PKG + "source.RecordSource\">" + reader + "</source></aggregator>"
                + "<destination>" + builder + fileWriter(out()) + "</destination></connector></dataflow>";

        assertMentions(rejected(config), "AggregateSource has no setting 'mode' (it takes no settings)");
    }

    @Test
    void aRejectedConfigLeavesAnExistingOutputFileAlone() throws Exception {
        // Settings are checked before the writer is set up, so a typo can't let it
        // open (and empty) its file first.
        Path existing = Files.writeString(dir.resolve("out.csv"), "keep me\n");

        rejected(flow(reader, "", builder + fileWriter(out() + " apend=\"true\"")));

        assertEquals("keep me\n", Files.readString(existing));
    }

    /** A writer that doesn't declare its settings, as code written outside the library may not. */
    public static class UndeclaredWriter extends io.github.xandoid.javapeppers.aleppo.writer.DestinationWriter {
        public boolean write(Object data) {
            return true;
        }

        public boolean close() {
            return true;
        }

        public boolean reset() {
            return true;
        }

        public void activate() {
        }
    }

    @Test
    void componentsThatDontDeclareSettingsAreNotChecked() {
        String writer = "<writer class=\"" + UndeclaredWriter.class.getName() + "\" anything=\"goes\"/>";

        assertNotNull(new ConfigurationLoader().initializeWithString(flow(reader, "", builder + writer)));
    }

    @Test
    void aFileWriterNamingFilesFromRecordsNeedsNoFile() {
        String writer = fileWriter("field=\"FIELD1\"");

        assertNotNull(new ConfigurationLoader().initializeWithString(flow(reader, "", builder + writer)));
    }

    // ---- the schema (dataflow.xsd) ----------------------------------------------------

    @Test
    void theSchemaIsPackagedWithTheLibrary() {
        assertNotNull(ConfigurationLoader.class.getResource("dataflow.xsd"));
    }

    @Test
    void aKnownElementInTheWrongPlaceIsRejected() {
        // <writer> is a known element, but not a process step.
        String process = "<process><writer class=\"" + PKG + "writer.FileRecordWriter\" " + out() + "/></process>";

        String errors = rejected(flow(reader, process, builder + fileWriter(out())));

        assertMentions(errors, "dataflow/connector", "'writer'", "filter, monitor, transform, action");
    }

    @Test
    void aConnectorWithoutAClassIsRejectedByTheSchema() {
        String config = flow(reader, "", builder + fileWriter(out())).replace(
                "<connector class=\"" + PKG + "connector.RecordConnector\">", "<connector>");

        assertMentions(rejected(config), "Attribute 'class' must appear on element 'connector'");
    }

    @Test
    void aBadValueForAFrameworkSettingIsRejected() {
        String config = flow(reader, "", builder + fileWriter(out())).replace(
                "connector.RecordConnector\">", "connector.RecordConnector\" minrows=\"ten\">");

        assertMentions(rejected(config), "minrows must be a whole number, 0 or more (or a ${...} reference), not 'ten'.");
    }

    @Test
    void aClassNameCanBeAReference() {
        System.setProperty("cet.writer", PKG + "writer.FileRecordWriter");
        try {
            String writer = "<writer class=\"${sysprop:cet.writer}\" " + out() + "/>";

            assertNotNull(new ConfigurationLoader().initializeWithString(flow(reader, "", builder + writer)));
        } finally {
            System.clearProperty("cet.writer");
        }
    }

    @Test
    void referencesAreAcceptedInTypedSettings() {
        System.setProperty("cet.copies", "2");
        try {
            String config = flow(reader, "", builder + fileWriter(out())).replace(
                    "connector.RecordConnector\">",
                    "connector.RecordConnector\" minrows=\"${sysprop:cet.min:-1}\" instances=\"${sysprop:cet.copies}\">");

            ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(config);

            assertNotNull(connectors);
            assertEquals(2, connectors.size(), "instances came from the reference");
        } finally {
            System.clearProperty("cet.copies");
        }
    }

    // ---- writers that can't open their file ------------------------------------------

    @Test
    void aWriterWhoseFolderIsMissingStopsTheLoadAndSaysWhy() {
        Path missing = dir.resolve("no-such-folder");

        String errors = rejected(flow(reader, "", builder + fileWriter("file=\"" + missing.resolve("out.csv") + "\"")));

        // It used to load, then fail on its first record with a NullPointerException.
        assertMentions(errors, "<writer> at dataflow/connector/destination: FileRecordWriter couldn't open its file: "
                + "the folder " + missing + " doesn't exist");
    }

    @Test
    void splitAndGzipWritersSayWhyToo() {
        Path missing = dir.resolve("no-such-folder");
        for (String cls : List.of("SplitFileWriter", "GZIPDataFileWriter")) {
            String writer = "<writer class=\"" + PKG + "writer." + cls + "\" file=\"" + missing.resolve("part") + "\" splits=\"2\"/>";

            assertMentions(rejected(flow(reader, "", builder + writer)),
                    cls + " couldn't open its file: the folder " + missing + " doesn't exist");
        }
    }

    @Test
    void aWriterWhoseFileIsAFolderSaysSo() throws Exception {
        Path folder = Files.createDirectory(dir.resolve("out.csv"));

        assertMentions(rejected(flow(reader, "", builder + fileWriter("file=\"" + folder + "\""))),
                "FileRecordWriter couldn't open its file: " + folder + " is a folder, not a file");
    }

    // ---- typed settings ---------------------------------------------------------------

    @Test
    void aFlagThatIsntTrueOrFalseIsRejected() {
        assertMentions(rejected(flow(reader, "", builder + fileWriter(out() + " append=\"yes\""))),
                "<writer> at dataflow/connector/destination: FileRecordWriter's 'append' must be true or false, not 'yes'");
    }

    @Test
    void aCountThatIsntAWholeNumberIsRejected() {
        String writer = "<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://localhost/x\" retries=\"three\"/>";

        assertMentions(rejected(flow(reader, "", builder + writer)),
                "HttpWriter's 'retries' must be a whole number, 0 or more, not 'three'");
    }

    @Test
    void aChoiceOutsideItsValuesIsRejected() {
        String writer = "<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://localhost/x\" method=\"GET\"/>";

        assertMentions(rejected(flow(reader, "", builder + writer)),
                "HttpWriter's 'method' must be POST, PUT or PATCH, not 'GET'");
    }

    @Test
    void aNumberThatIsntOneIsRejected() {
        String step = "<action class=\"" + PKG.replace("aleppo.", "") + "sambal.util.GridGeocodeGenerator\" "
                + "min_lat=\"0\" max_lat=\"north\" min_long=\"0\" max_long=\"1\" lat_incr=\"0.5\" long_incr=\"0.5\" "
                + "lat_tag=\"lat\" long_tag=\"long\"/>";

        assertMentions(rejected(flow(reader, "<process>" + step + "</process>", builder + fileWriter(out()))),
                "GridGeocodeGenerator's 'max_lat' must be a number, not 'north'");
    }

    @Test
    void typedValuesAreCheckedAfterReferencesAreFilledIn() {
        System.setProperty("cet.retries", "many");
        try {
            String writer = "<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://localhost/x\" "
                    + "retries=\"${sysprop:cet.retries}\"/>";

            // The message quotes the reference, not what it stands for (which could be a secret).
            assertMentions(rejected(flow(reader, "", builder + writer)),
                    "'retries' must be a whole number, 0 or more, not '${sysprop:cet.retries}'");
        } finally {
            System.clearProperty("cet.retries");
        }
    }

    @Test
    void choicesAndFlagsMatchInAnyCase() {
        String writer = fileWriter(out() + " append=\"FALSE\"");
        String csv = "<builder class=\"" + PKG + "builder.CsvBuilder\" line_ending=\"CRLF\" quote_all=\"True\"/>";

        assertNotNull(new ConfigurationLoader().initializeWithString(flow(reader, "", csv + writer)));
    }

    @Test
    void aConfigNamingTheSchemaForEditorsLoads() {
        String config = flow(reader, "", builder + fileWriter(out())).replace("<dataflow>",
                "<dataflow xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" "
                        + "xsi:noNamespaceSchemaLocation=\"https://example.invalid/dataflow.xsd\">");

        // The hint is for editors: the loader uses its own copy and fetches nothing
        // (example.invalid can't resolve, so a fetch would fail the load).
        assertNotNull(new ConfigurationLoader().initializeWithString(config));
    }

    // ---- a correct config -------------------------------------------------------------

    @Test
    void aCorrectConfigLoadsAndRunsWithoutLoggingErrors() throws Exception {
        try (LogCapture log = LogCapture.of("ConfigurationLoader")) {
            ArrayList<RecordConnector> connectors =
                    new ConfigurationLoader().initializeWithString(flow(reader, "", builder + fileWriter(out())));

            assertNotNull(connectors);
            assertTrue(new ProcessLauncher().process(connectors));
            assertEquals(List.of(), log.errors(), "optional settings left out aren't errors");
        }
        assertEquals(List.of("a,1", "b,2"), Files.readAllLines(dir.resolve("out.csv")));
    }
}
