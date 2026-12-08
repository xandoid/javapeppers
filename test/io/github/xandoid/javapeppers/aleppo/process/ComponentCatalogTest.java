package io.github.xandoid.javapeppers.aleppo.process;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.json.Json;
import javax.json.JsonObject;
import javax.json.JsonValue;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** ComponentCatalog lists the components a config can use, with their settings. */
class ComponentCatalogTest {

    private static final String PKG = "io.github.xandoid.javapeppers.aleppo.";

    private static ComponentCatalog catalog;
    private static Map<String, ComponentCatalog.Component> byName;

    @BeforeAll
    static void build() {
        catalog = ComponentCatalog.build();
        // Library classes only: tests put helper components in the same packages.
        byName = catalog.components().stream()
                .filter(c -> !isTestClass(c.className()))
                .collect(Collectors.toMap(ComponentCatalog.Component::className, c -> c));
    }

    private static boolean isTestClass(String name) {
        try {
            return Class.forName(name, false, ComponentCatalogTest.class.getClassLoader())
                    .getProtectionDomain().getCodeSource().getLocation().getPath().contains("test-classes");
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private static ComponentCatalog.Component component(String name) {
        ComponentCatalog.Component c = byName.get(PKG + name);
        assertTrue(c != null, name + " should be in the catalog");
        return c;
    }

    @Test
    void listsTheLibrarysComponentsUnderTheirElements() {
        assertEquals(List.of("writer"), component("writer.HttpWriter").elements());
        assertEquals(List.of("reader"), component("reader.FileSourceReader").elements());
        assertEquals(List.of("parser"), component("parser.DelimiterParser").elements(), "now has a no-argument constructor");
        assertEquals(List.of("builder"), component("builder.CsvBuilder").elements());
        assertEquals(List.of("connector"), component("connector.RecordConnector").elements());
        assertEquals(List.of("observer"), component("observer.FileOutput").elements());
        assertEquals(List.of("source"), component("source.RecordSource").elements());
        assertEquals(List.of("concentrator"), component("source.SimpleRecordConcentrator").elements());
    }

    @Test
    void aComponentIsListedOnlyUnderItsMostSpecificElement() {
        assertEquals(List.of("filter"), component("filter.FieldFilter").elements(), "not also an action");
        assertEquals(List.of("transform"), component("transform.CaseTransform").elements());
        assertEquals(List.of("monitor"), component("monitor.FlowCountMonitor").elements());
        assertEquals(List.of("action"), component("action.NullAction").elements());
        assertEquals(List.of("aggregator"), component("source.AggregateSource").elements(), "not also a source");
    }

    @Test
    void abstractAndHelperClassesAreLeftOut() {
        assertFalse(byName.containsKey(PKG + "writer.DestinationWriter"));
        assertFalse(byName.containsKey(PKG + "source.SourceConcentrator"));
        assertFalse(byName.containsKey(PKG + "common.DataCapsule"));
        assertFalse(byName.containsKey(PKG + "process.ConfigurationLoader"));
    }

    @Test
    void settingsComeWithTheirTypes() {
        Settings http = component("writer.HttpWriter").settings();

        assertEquals(List.of("POST", "PUT", "PATCH"), http.find("method").orElseThrow().choices());
        assertEquals(Settings.Type.COUNT, http.find("retries").orElseThrow().type());
        assertEquals(Settings.Type.SECRET, http.find("password").orElseThrow().type());
        assertEquals(Settings.Type.FLAG, component("connector.RecordConnector").settings().find("doheader").orElseThrow().type());
    }

    @Test
    void onlyTheAleppoProcessFamilyLeavesItsSettingsUndeclared() {
        List<String> undeclared = byName.values().stream().filter(c -> !c.settings().isDeclared())
                .map(ComponentCatalog.Component::simpleName).sorted().toList();

        assertEquals(List.of("AleppoProcess", "FlowCtrlNode"), undeclared);
    }

    @Test
    void everyDeclaredDefaultIsAValueOfItsSettingsType() {
        List<String> wrong = new ArrayList<>();
        for (ComponentCatalog.Component c : byName.values()) {
            for (Settings.Setting s : c.settings().list()) {
                String problem = s.problem(s.defaultValue());
                if (problem != null) {
                    wrong.add(c.simpleName() + "." + s.name() + " " + problem);
                }
            }
        }
        assertEquals(List.of(), wrong);
    }

    @Test
    void nothingIsSkipped() {
        assertEquals(List.of(), catalog.skipped());
    }

    @Test
    void theJsonListsComponentsAndTheirSettings() {
        JsonObject json = Json.createReader(new StringReader(catalog.toJson())).readObject();

        assertEquals(PKG + "writer.DestinationWriter", json.getJsonObject("elements").getString("writer"));
        JsonObject http = json.getJsonArray("components").getValuesAs(JsonObject.class).stream()
                .filter(c -> c.getString("class").equals(PKG + "writer.HttpWriter")).findFirst().orElseThrow();
        assertEquals("HttpWriter", http.getString("name"));
        assertTrue(http.getBoolean("declared"));
        JsonObject method = http.getJsonArray("settings").getValuesAs(JsonObject.class).stream()
                .filter(s -> s.getString("name").equals("method")).findFirst().orElseThrow();
        assertEquals("choice", method.getString("type"));
        assertEquals("POST", method.getString("default"));
        assertEquals(3, method.getJsonArray("choices").size());
        JsonObject url = http.getJsonArray("settings").getJsonObject(0);
        assertTrue(url.getBoolean("required"));
        assertNull(url.get("default"), "no default, no member");

        JsonObject writer = json.getJsonArray("components").getValuesAs(JsonObject.class).stream()
                .filter(c -> c.getString("class").equals(PKG + "writer.FileRecordWriter")).findFirst().orElseThrow();
        assertEquals(List.of("file", "field"), writer.getJsonArray("oneOf").getJsonArray(0).getValuesAs(
                v -> ((javax.json.JsonString) v).getString()));

        JsonObject process = json.getJsonArray("components").getValuesAs(JsonObject.class).stream()
                .filter(c -> c.getString("class").equals(PKG + "action.AleppoProcess")).findFirst().orElseThrow();
        assertFalse(process.getBoolean("declared"));
        assertFalse(process.containsKey("settings"));
    }

    @Test
    void jsonStringsAreEscaped() {
        assertEquals("\"a\\\"b\\\\c\\nd\\u0001\"", ComponentCatalog.json("a\"b\\c\nd\u0001"));
        assertEquals(JsonValue.ValueType.STRING,
                Json.createReader(new StringReader("[" + ComponentCatalog.json("tab\there") + "]")).readArray().get(0).getValueType());
    }

    @Test
    void theMarkdownHasASectionPerElementAndATablePerComponent() {
        String md = catalog.toMarkdown();

        assertTrue(md.contains("## `<writer>`"));
        assertTrue(md.contains("### HttpWriter"));
        assertTrue(md.contains("| `method` | `POST` \\| `PUT` \\| `PATCH` |  | `POST` | the HTTP method |"), md);
        assertTrue(md.contains("| `header.*` | text |"));
        assertTrue(md.contains("Needs at least one of `file`, `field`."));
        assertTrue(md.contains("### LogRecordWriter\n\n`" + PKG + "writer.LogRecordWriter`\n\nTakes no settings."));
    }

    // ---- the generated files ----------------------------------------------------------

    /** The catalog of the library's own classes, as the checked-in files are generated from. */
    private static ComponentCatalog libraryOnly() {
        return catalog.only(c -> !isTestClass(c.className()));
    }

    private static final String REGENERATE = " is out of date: regenerate it with ComponentCatalog (see its header)";

    @Test
    void theCheckedInComponentsXsdMatchesTheCode() throws Exception {
        Path xsd = Path.of("src/io/github/xandoid/javapeppers/aleppo/process/dataflow-components.xsd");

        assertEquals(libraryOnly().toXsd(), Files.readString(xsd), xsd + REGENERATE);
    }

    @Test
    void theCheckedInComponentReferenceMatchesTheCode() throws Exception {
        Path md = Path.of("docs/components.md");

        assertEquals(libraryOnly().toMarkdown(), Files.readString(md), md + REGENERATE);
    }

    /** dataflow.xsd as an editor reads it: from its file, following the include. */
    private static javax.xml.validation.Validator editorValidator() throws Exception {
        javax.xml.validation.SchemaFactory f =
                javax.xml.validation.SchemaFactory.newInstance(javax.xml.XMLConstants.W3C_XML_SCHEMA_NS_URI);
        return f.newSchema(Path.of("src/io/github/xandoid/javapeppers/aleppo/process/dataflow.xsd").toFile()).newValidator();
    }

    private static void validate(String config) throws Exception {
        editorValidator().validate(new javax.xml.transform.stream.StreamSource(new StringReader(config)));
    }

    private static String flow(String writer) {
        return "<dataflow><connector class=\"" + PKG + "connector.RecordConnector\">"
                + "<source class=\"" + PKG + "source.RecordSource\"><reader class=\"" + PKG + "reader.FileSourceReader\" file=\"in.txt\"/></source>"
                + "<destination>" + writer + "</destination></connector></dataflow>";
    }

    @Test
    void anEditorCanLoadTheSchemaAndItsInclude() throws Exception {
        validate(flow("<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://x\" method=\"PUT\" retries=\"2\"/>"));
    }

    @Test
    void theSuggestionsRejectNothing() throws Exception {
        // Any class, any attribute and any value: ConfigurationLoader checks each class's own settings.
        validate(flow("<writer class=\"com.example.MyWriter\" method=\"GET\" append=\"sometimes\" colour=\"red\"/>"));
    }

    @Test
    void theSchemaSuggestsEachElementsClassesAndSettings() throws Exception {
        String xsd = Files.readString(Path.of("src/io/github/xandoid/javapeppers/aleppo/process/dataflow-components.xsd"));
        String writerClasses = xsd.substring(xsd.indexOf("<xs:simpleType name=\"writerClass\">"),
                xsd.indexOf("<xs:attributeGroup name=\"writerSettings\">"));
        String writerSettings = xsd.substring(xsd.indexOf("<xs:attributeGroup name=\"writerSettings\">"),
                xsd.indexOf("</xs:attributeGroup>", xsd.indexOf("<xs:attributeGroup name=\"writerSettings\">")));

        assertTrue(writerClasses.contains("<xs:enumeration value=\"" + PKG + "writer.HttpWriter\">"));
        assertFalse(writerClasses.contains("reader.FileSourceReader"));
        assertTrue(writerSettings.contains("<xs:attribute name=\"method\">"));
        assertTrue(writerSettings.contains("HttpWriter: the HTTP method (POST, PUT, PATCH; default POST)"));
        assertTrue(writerSettings.contains("<xs:enumeration value=\"PATCH\"/>"));
        assertTrue(writerSettings.contains("<xs:attribute name=\"append\" type=\"suggestFlag\">"));
        assertFalse(writerSettings.contains("name=\"header.\""), "a family of settings can't be declared");
    }

    // ---- the command ------------------------------------------------------------------

    private static String[] run(int expectedStatus, String... args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int status = ComponentCatalog.run(args, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
        assertEquals(expectedStatus, status, err.toString(StandardCharsets.UTF_8));
        return new String[]{out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8)};
    }

    @Test
    void theCommandPrintsJsonByDefault() {
        String out = run(0)[0];

        assertTrue(Json.createReader(new StringReader(out)).readObject().containsKey("components"));
    }

    @Test
    void theCommandWritesMarkdownToAFile(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("components.md");

        String[] outErr = run(0, "--format", "markdown", "--out", file.toString());

        assertEquals("", outErr[0]);
        assertTrue(outErr[1].startsWith("Wrote "), outErr[1]);
        assertTrue(Files.readString(file).startsWith("# Dataflow components"));
    }

    @Test
    void theCommandRejectsBadOptions() {
        assertTrue(run(2, "--format", "yaml")[1].contains("--format must be json, markdown or xsd, not yaml"));
        assertTrue(run(2, "--verbose")[1].contains("unknown option --verbose"));
        assertTrue(run(2, "--out")[1].contains("--out needs a file name"));
        assertTrue(run(0, "--help")[0].startsWith("Usage: ComponentCatalog"));
    }

    @Test
    void theCommandSearchesMorePackagesWhenAsked() {
        String example = "io.github.xandoid.catalogexample.ExampleWriter";
        assertFalse(run(0)[0].contains(example), "outside the library's packages");

        JsonObject json = Json.createReader(new StringReader(run(0, "--package", "io.github.xandoid.catalogexample")[0])).readObject();

        JsonObject writer = json.getJsonArray("components").getValuesAs(JsonObject.class).stream()
                .filter(c -> c.getString("class").equals(example)).findFirst().orElseThrow();
        assertEquals("writer", writer.getJsonArray("elements").getString(0));
        assertEquals("choice", writer.getJsonArray("settings").getJsonObject(0).getString("type"));
    }
}
