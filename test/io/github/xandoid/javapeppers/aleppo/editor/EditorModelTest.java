package io.github.xandoid.javapeppers.aleppo.editor;

import io.github.xandoid.javapeppers.aleppo.process.ConfigurationLoader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** EditorModel and FlowStructure: building a config step by step. */
class EditorModelTest {

    private static final String PKG = "io.github.xandoid.javapeppers.aleppo.";
    private static final List<Integer> CONNECTOR = List.of(0);
    private static final List<Integer> SOURCE = List.of(0, 0);
    private static final List<Integer> DESTINATION = List.of(0, 1);

    @TempDir
    Path dir;

    @Test
    void aNewConfigIsAConnectorWithASourceAndADestination() {
        EditorModel m = EditorModel.newConfig();

        assertEquals("source", m.element(SOURCE).name());
        assertEquals("destination", m.element(DESTINATION).name());
        assertTrue(m.isDirty(), "a new config isn't saved");
        assertNull(m.file());
        assertTrue(m.text().contains("xsi:noNamespaceSchemaLocation=\"" + FlowStructure.SCHEMA_URL + "\""));
    }

    @Test
    void aConfigBuiltInTheEditorChecksCleanAndLoads() throws Exception {
        Path in = Files.writeString(dir.resolve("in.csv"), "a,1\n");
        EditorModel m = EditorModel.newConfig();

        List<Integer> reader = m.addChild(SOURCE, "reader", PKG + "reader.FileSourceReader");
        m.setSetting(reader, "file", in.toString());
        m.addChild(SOURCE, "parser", PKG + "parser.DelimiterParser");
        m.addChild(DESTINATION, "builder", PKG + "builder.CsvBuilder");
        List<Integer> writer = m.addChild(DESTINATION, "writer", PKG + "writer.FileRecordWriter");
        m.setSetting(writer, "file", dir.resolve("out.csv").toString());

        assertEquals(List.of(), ConfigurationLoader.check(m.text()));
        assertTrue(new ConfigurationLoader().initializeWithString(m.text()).size() == 1);
    }

    @Test
    void childrenGoWhereTheyAreBestWritten() throws Exception {
        EditorModel m = EditorModel.newConfig();

        List<Integer> process = m.addChild(CONNECTOR, "process", null);
        List<Integer> observers = m.addChild(CONNECTOR, "observers", null);

        assertEquals(List.of(0, 1), observers, "after the source, before process");
        assertEquals(List.of("source", "observers", "process", "destination"),
                m.element(CONNECTOR).children().stream().map(ConfigDocument.Element::name).toList());
        assertEquals(List.of(0, 1), process, "where it went when it was added");
    }

    @Test
    void processStepsAreAddedInTheOrderGiven() throws Exception {
        EditorModel m = EditorModel.newConfig();
        List<Integer> process = m.addChild(CONNECTOR, "process", null);

        m.addChild(process, "transform", PKG + "transform.CaseTransform");
        m.addChild(process, "filter", PKG + "filter.FieldFilter");

        assertEquals(List.of("transform", "filter"),
                m.element(process).children().stream().map(ConfigDocument.Element::name).toList());
    }

    @Test
    void onlyWhatTheStructureAllowsCanBeAdded() throws Exception {
        EditorModel m = EditorModel.newConfig();

        assertFalse(FlowStructure.canAdd(m.element(CONNECTOR), "source"), "it has one");
        assertFalse(FlowStructure.canAdd(m.element(CONNECTOR), "aggregator"), "a source or an aggregator, not both");
        assertTrue(FlowStructure.canAdd(m.element(CONNECTOR), "destination"));
        assertFalse(FlowStructure.canAdd(m.element(SOURCE), "writer"));
        m.addChild(SOURCE, "reader", PKG + "reader.StdSourceReader");
        assertFalse(FlowStructure.canAdd(m.element(SOURCE), "reader"), "one reader");
        assertThrows(IllegalArgumentException.class, () -> m.addChild(SOURCE, "reader", PKG + "reader.StdSourceReader"));
    }

    @Test
    void aBlankValueRemovesTheSettingButNotTheClass() throws Exception {
        EditorModel m = EditorModel.newConfig();
        List<Integer> writer = m.addChild(DESTINATION, "writer", PKG + "writer.FileRecordWriter");

        m.setSetting(writer, "file", "out.csv");
        m.setSetting(writer, "file", "");
        m.setSetting(writer, "class", "");

        assertNull(m.element(writer).get("file"));
        assertEquals("", m.element(writer).get("class"));
    }

    @Test
    void typingIntoOneSettingIsOneUndoStep() throws Exception {
        EditorModel m = EditorModel.newConfig();
        List<Integer> writer = m.addChild(DESTINATION, "writer", PKG + "writer.FileRecordWriter");
        String before = m.text();

        for (String v : List.of("o", "ou", "out", "out.", "out.csv")) {
            m.setSetting(writer, "file", v);
        }
        m.undo();

        assertEquals(before, m.text());
        m.redo();
        assertEquals("out.csv", m.element(writer).get("file"));
    }

    @Test
    void structuralChangesUndoOneAtATime() throws Exception {
        EditorModel m = EditorModel.newConfig();
        String start = m.text();
        List<Integer> process = m.addChild(CONNECTOR, "process", null);
        m.addChild(process, "filter", PKG + "filter.FieldFilter");
        List<Integer> second = m.addChild(process, "filter", PKG + "filter.KeyFilter");
        String twoFilters = m.text();

        m.move(second, -1);
        assertEquals("filter: KeyFilter", FlowStructure.label(m.element(List.of(0, 1, 0))));
        m.undo();
        assertEquals(twoFilters, m.text());
        m.remove(process);
        m.undo();
        m.undo();
        m.undo();
        m.undo();
        assertEquals(start, m.text());
        assertFalse(m.canUndo());
    }

    @Test
    void aMoveThatCantHappenChangesNothing() throws Exception {
        EditorModel m = EditorModel.newConfig();
        m.addChild(SOURCE, "reader", PKG + "reader.StdSourceReader");
        m.undo();
        assertTrue(m.canRedo());

        assertEquals(SOURCE, m.move(SOURCE, -1));
        assertTrue(m.canRedo(), "redo is kept");
        assertFalse(m.canMove(List.of(), 1), "not the dataflow element");
    }

    @Test
    void renamingASettingKeepsItsValue() throws Exception {
        EditorModel m = EditorModel.newConfig();
        List<Integer> writer = m.addChild(DESTINATION, "writer", PKG + "writer.HttpWriter");
        m.setSetting(writer, "header.X-Ky", "secret");

        m.renameSetting(writer, "header.X-Ky", "header.X-Key");

        assertEquals("secret", m.element(writer).get("header.X-Key"));
        assertNull(m.element(writer).get("header.X-Ky"));
    }

    @Test
    void listenersHearWhatKindOfChange() throws Exception {
        EditorModel m = EditorModel.newConfig();
        List<EditorModel.Change> heard = new ArrayList<>();
        m.addListener(heard::add);

        List<Integer> writer = m.addChild(DESTINATION, "writer", PKG + "writer.NullWriter");
        m.setSetting(writer, "class", PKG + "writer.StdDestinationWriter");
        m.setSetting(CONNECTOR, "maxrows", "5");
        m.undo();

        assertEquals(List.of(EditorModel.Change.STRUCTURE, EditorModel.Change.STRUCTURE,
                EditorModel.Change.VALUE, EditorModel.Change.ALL), heard);
    }

    @Test
    void savingAndOpeningKeepTheText() throws Exception {
        EditorModel m = EditorModel.newConfig();
        Path file = dir.resolve("flow.xml");

        m.saveAs(file);
        assertFalse(m.isDirty());
        m.setSetting(CONNECTOR, "maxrows", "5");
        assertTrue(m.isDirty());
        m.save();

        EditorModel reopened = EditorModel.open(file);
        assertEquals(m.text(), reopened.text());
        assertEquals("5", reopened.element(CONNECTOR).get("maxrows"));
        assertFalse(reopened.isDirty());
    }

    @Test
    void openingKeepsCommentsAndFormatting() throws Exception {
        String text = "<?xml version=\"1.0\"?>\n<!-- keep -->\n<dataflow>\n\t<connector class='" + PKG
                + "connector.RecordConnector'   maxrows='1'>\n\t</connector>\n</dataflow>\n";
        Path file = Files.writeString(dir.resolve("flow.xml"), text);
        EditorModel m = EditorModel.open(file);

        m.setSetting(CONNECTOR, "maxrows", "2");
        m.save();

        assertEquals(text.replace("maxrows='1'", "maxrows='2'"), Files.readString(file));
    }

    @Test
    void labelsNameTheClassOrTheName() throws Exception {
        EditorModel m = EditorModel.newConfig();
        List<Integer> writer = m.addChild(DESTINATION, "writer", "");

        assertEquals("connector: RecordConnector", FlowStructure.label(m.element(CONNECTOR)));
        assertEquals("writer: (choose a class)", FlowStructure.label(m.element(writer)));
        assertEquals("destination", FlowStructure.label(m.element(DESTINATION)));
        List<Integer> record = m.addChild(writer, "record", null);
        assertEquals("record: record", FlowStructure.label(m.element(record)));
    }
}
