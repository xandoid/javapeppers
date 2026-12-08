package io.github.xandoid.javapeppers.aleppo.editor;

import io.github.xandoid.javapeppers.aleppo.process.ComponentCatalog;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JLabel;
import javax.swing.JTextField;
import java.awt.Component;
import java.awt.Container;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The form for an element: a field per setting, changes reported as typed. (No window is shown.) */
class SettingsFormTest {

    private static final String PKG = "io.github.xandoid.javapeppers.aleppo.";
    private static ComponentCatalog catalog;

    @BeforeAll
    static void catalog() {
        catalog = ComponentCatalog.build();
    }

    private final List<String> reported = new ArrayList<>();

    private SettingsForm form(String elementXml) throws Exception {
        ConfigDocument doc = ConfigDocument.parse("<dataflow><connector class=\"" + PKG
                + "connector.RecordConnector\"><destination>" + elementXml + "</destination></connector></dataflow>");
        return new SettingsForm(doc.find(List.of(0, 0, 0)), catalog, List.of(), new SettingsForm.Listener() {
            public void set(String name, String value) {
                reported.add(name + "=" + value);
            }

            public void rename(String from, String to) {
                reported.add(from + "->" + to);
            }

            public void classChosen(String className) {
                reported.add("class:" + className);
            }
        });
    }

    private static <T extends Component> List<T> all(Container c, Class<T> type) {
        List<T> found = new ArrayList<>();
        for (Component child : c.getComponents()) {
            if (type.isInstance(child)) {
                found.add(type.cast(child));
            }
            if (child instanceof Container sub) {
                found.addAll(all(sub, type));
            }
        }
        return found;
    }

    private static List<String> labels(Container c) {
        return all(c, JLabel.class).stream().map(JLabel::getText).toList();
    }

    @Test
    void aComponentGetsAFieldPerSettingWithItsHelp() throws Exception {
        SettingsForm f = form("<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://x\"/>");
        List<String> labels = labels(f);

        assertTrue(labels.contains("url *"), labels.toString());
        assertTrue(labels.contains("method"));
        assertTrue(labels.stream().anyMatch(l -> l.contains("The HTTP method. Default: POST.")), labels.toString());
        assertTrue(labels.stream().anyMatch(l -> l.contains("header.…: an extra request header")), labels.toString());
        assertTrue(all(f, JTextField.class).stream().anyMatch(t -> t.getText().equals("http://x")));
    }

    @Test
    void choicesAndFlagsAreOfferedTheirValues() throws Exception {
        SettingsForm f = form("<writer class=\"" + PKG + "writer.FileRecordWriter\" file=\"o.csv\" append=\"true\"/>");

        @SuppressWarnings("unchecked")
        JComboBox<String> append = all(f, JComboBox.class).stream()
                .filter(b -> "true".equals(b.getSelectedItem())).findFirst().orElseThrow();
        assertEquals(3, append.getItemCount(), "blank, true, false");
    }

    @Test
    void typingReportsTheNewValue() throws Exception {
        SettingsForm f = form("<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://x\"/>");
        JTextField url = all(f, JTextField.class).stream().filter(t -> t.getText().equals("http://x")).findFirst().orElseThrow();

        url.setText("http://y");

        assertEquals("url=http://y", reported.get(reported.size() - 1));
    }

    @Test
    void aBadValueIsMarkedAsYouType() throws Exception {
        SettingsForm f = form("<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://x\" retries=\"1\"/>");
        JTextField retries = all(f, JTextField.class).stream().filter(t -> t.getText().equals("1")).findFirst().orElseThrow();

        retries.setText("three");

        assertEquals("Retries must be a whole number, 0 or more.", retries.getToolTipText());
        retries.setText("3");
        assertEquals(null, retries.getToolTipText());
    }

    @Test
    void aPlainTextSecretIsPointedOut() throws Exception {
        SettingsForm f = form("<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://x\" password=\"hunter2\"/>");

        assertTrue(labels(f).stream().anyMatch(l -> l.contains("Saved as plain text")), labels(f).toString());
        JTextField pwd = all(f, JTextField.class).stream().filter(t -> t.getText().equals("hunter2")).findFirst().orElseThrow();
        pwd.setText("${env:API_PASSWORD}");
        assertTrue(labels(f).stream().noneMatch(l -> l.contains("Saved as plain text")));
    }

    @Test
    void anAttributeTheClassDoesntTakeIsShownWithAWarning() throws Exception {
        SettingsForm f = form("<writer class=\"" + PKG + "writer.HttpWriter\" url=\"http://x\" ulr=\"oops\"/>");

        assertTrue(labels(f).stream().anyMatch(l -> l.contains("Not a setting of this class")), labels(f).toString());
        assertTrue(all(f, JTextField.class).stream().anyMatch(t -> t.getText().equals("ulr")));
    }

    @Test
    void anUnknownClassGetsFreeSettings() throws Exception {
        SettingsForm f = form("<writer class=\"com.example.MyWriter\" level=\"3\"/>");

        assertTrue(labels(f).stream().anyMatch(l -> l.contains("isn't in the catalog")), labels(f).toString());
        assertTrue(all(f, JTextField.class).stream().anyMatch(t -> t.getText().equals("level")));
    }

    @Test
    void elementsWithoutAClassUseTheirOwnSettings() throws Exception {
        ConfigDocument doc = ConfigDocument.parse("<dataflow><connector class=\"c\"><destination maxrows=\"9\"/></connector></dataflow>");
        SettingsForm f = new SettingsForm(doc.find(List.of(0, 0)), catalog, List.of(), null);

        assertTrue(labels(f).contains("maxrows"));
        assertTrue(all(f, JComponent.class).stream().noneMatch(c -> c instanceof JComboBox), "no class to choose");
    }
}
