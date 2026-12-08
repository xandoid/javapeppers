package io.github.xandoid.javapeppers.aleppo.editor;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.process.ComponentCatalog;

import javax.swing.BorderFactory;
import javax.swing.Box;
import javax.swing.DefaultListCellRenderer;
import javax.swing.JButton;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JFileChooser;
import javax.swing.JLabel;
import javax.swing.JList;
import javax.swing.JPanel;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.UIManager;
import javax.swing.border.Border;
import javax.swing.event.DocumentEvent;
import javax.swing.event.DocumentListener;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Font;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;
import java.awt.event.FocusAdapter;
import java.awt.event.FocusEvent;
import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * The form for one element of a config: its class (for a component), a field
 * for each setting its class declares, chosen by the setting's type, and its
 * other attributes. Changes are passed on as they are typed.
 */
final class SettingsForm extends JPanel {

    private static final long serialVersionUID = 1L;

    /** What the form reports. */
    interface Listener {
        /** A setting's new value; blank to remove it. */
        void set(String name, String value);

        /** An attribute renamed in the "other settings" list. */
        void rename(String from, String to);

        /** A different class chosen (the form should be rebuilt). */
        void classChosen(String className);
    }

    private final Listener listener;
    private final JPanel rows = new JPanel(new GridBagLayout());
    private int row;
    /** Set while the form fills its fields, so that isn't reported as a change. */
    private boolean filling = true;

    SettingsForm(ConfigDocument.Element element, ComponentCatalog catalog, List<String> problems, Listener listener) {
        super(new BorderLayout());
        this.listener = listener;
        setBorder(BorderFactory.createEmptyBorder(12, 14, 12, 14));

        // Heading: the element and what it is for.
        JLabel title = new JLabel("<" + element.name() + ">");
        title.setFont(title.getFont().deriveFont(Font.BOLD, title.getFont().getSize2D() + 3));
        addWide(title);
        addWide(help(FlowStructure.description(element.name())));

        for (String p : problems) {
            JTextArea t = wrapped(p);
            t.setForeground(errorColor());
            addWide(t);
        }

        Settings settings;
        boolean component = FlowStructure.isComponent(element.name());
        if (component) {
            String cls = element.get("class") == null ? "" : element.get("class").trim();
            ComponentCatalog.Component known = catalog.components().stream()
                    .filter(c -> c.className().equals(cls)).findFirst().orElse(null);
            addSpace();
            addClassRow(element, catalog, cls);
            if (known == null) {
                settings = Settings.UNDECLARED;
                addWide(help(cls.isEmpty() ? "Choose a class to see its settings."
                        : "This class isn't in the catalog, so its settings aren't known: add them below."));
            } else if (!known.settings().isDeclared()) {
                settings = Settings.UNDECLARED;
                addWide(help(known.simpleName() + " doesn't declare its settings, so they aren't checked: add them below."));
            } else {
                settings = known.settings();
            }
        } else {
            settings = FlowStructure.ownSettings(element.name());
        }

        List<Settings.Setting> fields = settings.list().stream().filter(s -> !s.prefix()).toList();
        if (!fields.isEmpty()) {
            addSpace();
            addHeading("Settings");
            for (Settings.Setting s : fields) {
                addSetting(s, element.get(s.name()));
            }
            for (List<String> group : settings.oneOfGroups()) {
                addWide(help("Give at least one of: " + String.join(", ", group) + "."));
            }
        } else if (settings.isDeclared() && settings.list().isEmpty() && component) {
            addWide(help("It takes no settings."));
        }

        // Every other attribute: undeclared ones, a prefix family's members (header.X-Key), mistakes.
        List<String> others = new ArrayList<>();
        for (Map.Entry<String, String> a : element.values().entrySet()) {
            String name = a.getKey();
            boolean declared = fields.stream().anyMatch(s -> s.name().equals(name));
            if (!declared && !name.equals("class") && !name.startsWith("xmlns") && !name.startsWith("xsi:")) {
                others.add(name);
            }
        }
        boolean takesOthers = !settings.isDeclared() || settings.list().stream().anyMatch(Settings.Setting::prefix);
        if (!others.isEmpty() || takesOthers) {
            addSpace();
            addHeading(settings.isDeclared() ? "Other settings" : "Settings");
            for (Settings.Setting s : settings.list()) {
                if (s.prefix()) {
                    addWide(help(s.name() + "…: " + s.description()));
                }
            }
            for (String name : others) {
                String why = settings.isDeclared() && settings.find(name).isEmpty()
                        ? "Not a setting of this class: the config won't load with it." : null;
                addOther(name, element.get(name), why);
            }
            JButton add = new JButton("Add setting");
            add.addActionListener(e -> {
                rows.remove(add); // it moves below the new row
                JTextField name = addOther("", "", null);
                placeButton(add);
                rows.revalidate();
                rows.repaint();
                name.requestFocusInWindow();
            });
            placeButton(add);
        }

        // Push everything to the top.
        GridBagConstraints filler = constraints(0, 10_000, 2);
        filler.weighty = 1;
        rows.add(Box.createGlue(), filler);
        add(rows, BorderLayout.CENTER);
        filling = false;
    }

    // ----- rows -------------------------------------------------------------

    private void addClassRow(ConfigDocument.Element element, ComponentCatalog catalog, String current) {
        List<String> classes = catalog.components().stream()
                .filter(c -> c.elements().contains(element.name()))
                .map(ComponentCatalog.Component::className).sorted((a, b) -> simple(a).compareTo(simple(b))).toList();
        JComboBox<String> box = new JComboBox<>(classes.toArray(String[]::new));
        box.setEditable(true);
        box.setSelectedItem(current);
        box.setRenderer(new DefaultListCellRenderer() {
            private static final long serialVersionUID = 1L;

            @Override
            public Component getListCellRendererComponent(JList<?> list, Object value, int index, boolean selected, boolean focus) {
                String v = String.valueOf(value);
                String text = index < 0 ? v : "<html>" + esc(simple(v)) + " <font color='gray'>"
                        + esc(v.contains(".") ? v.substring(0, v.lastIndexOf('.')) : "") + "</font></html>";
                return super.getListCellRendererComponent(list, text, index, selected, focus);
            }
        });
        Runnable commit = () -> {
            Object v = box.getEditor().getItem();
            String chosen = v == null ? "" : v.toString().trim();
            if (!filling && !chosen.equals(current)) {
                listener.classChosen(chosen);
            }
        };
        box.addActionListener(e -> commit.run());
        box.getEditor().getEditorComponent().addFocusListener(new FocusAdapter() {
            @Override
            public void focusLost(FocusEvent e) {
                commit.run();
            }
        });
        addRow("class", true, box, "The component to use. Pick one, or type the name of your own class.");
    }

    private void addSetting(Settings.Setting s, String value) {
        String v = value == null ? "" : value;
        JComponent field;
        JTextField text;
        switch (s.type()) {
            case FLAG, CHOICE -> {
                List<String> items = new ArrayList<>();
                items.add("");
                items.addAll(s.type() == Settings.Type.FLAG ? List.of("true", "false") : s.choices());
                JComboBox<String> box = new JComboBox<>(items.toArray(String[]::new));
                box.setEditable(true); // a ${...} reference must fit too
                box.setSelectedItem(v);
                text = (JTextField) box.getEditor().getEditorComponent();
                box.addActionListener(e -> {
                    if (!filling) {
                        Object item = box.getSelectedItem();
                        listener.set(s.name(), item == null ? "" : item.toString());
                    }
                });
                field = box;
            }
            case FILE, FOLDER -> {
                text = new JTextField(v);
                JButton browse = new JButton("Browse…");
                browse.addActionListener(e -> {
                    JFileChooser chooser = new JFileChooser(text.getText().isBlank() ? null : new File(text.getText()));
                    chooser.setFileSelectionMode(s.type() == Settings.Type.FOLDER
                            ? JFileChooser.DIRECTORIES_ONLY : JFileChooser.FILES_ONLY);
                    if (chooser.showDialog(this, "Choose") == JFileChooser.APPROVE_OPTION) {
                        text.setText(chooser.getSelectedFile().getPath());
                    }
                });
                JPanel p = new JPanel(new BorderLayout(6, 0));
                p.setOpaque(false);
                p.add(text, BorderLayout.CENTER);
                p.add(browse, BorderLayout.EAST);
                field = p;
            }
            default -> {
                text = new JTextField(v);
                field = text;
            }
        }
        List<String> notes = new ArrayList<>();
        notes.add(capitalize(s.description()) + ".");
        switch (s.type()) {
            case FLAG -> notes.add("true or false.");
            case COUNT -> notes.add("A whole number.");
            case NUMBER -> notes.add("A number.");
            default -> {
            }
        }
        if (s.defaultValue() != null) {
            notes.add("Default: " + s.defaultValue() + ".");
        }
        JLabel helpLabel = help(String.join(" ", notes));
        JLabel secretHint = s.type() == Settings.Type.SECRET ? help("") : null;
        Border normal = text.getBorder();
        Consumer<String> check = t -> {
            String problem = s.problem(t);
            text.setBorder(problem == null ? normal : BorderFactory.createCompoundBorder(
                    BorderFactory.createLineBorder(errorColor()), normal));
            text.setToolTipText(problem == null ? null : capitalize(s.name() + " " + problem) + ".");
            if (secretHint != null) {
                boolean plain = !t.isBlank() && !t.contains("${");
                secretHint.setText(plain ? "Saved as plain text in the config. ${env:NAME} or ${file:/path} keeps it out." : "");
                secretHint.setForeground(plain ? errorColor() : helpLabel.getForeground());
            }
        };
        check.accept(v);
        onChange(text, t -> {
            check.accept(t);
            if (!filling) {
                listener.set(s.name(), t);
            }
        });
        addRow(s.name(), s.required(), field, null);
        addWide(helpLabel, 1);
        if (secretHint != null) {
            addWide(secretHint, 1);
        }
    }

    private void placeButton(JButton button) {
        GridBagConstraints c = constraints(0, row++, 2);
        c.fill = GridBagConstraints.NONE;
        c.anchor = GridBagConstraints.WEST;
        rows.add(button, c);
    }

    /** A free attribute: its name and value both editable. Returns the name field. */
    private JTextField addOther(String name, String value, String warning) {
        JTextField nameField = new JTextField(name, 12);
        JTextField valueField = new JTextField(value);
        String[] current = {name};
        nameField.addFocusListener(new FocusAdapter() {
            @Override
            public void focusLost(FocusEvent e) {
                String to = nameField.getText().trim();
                if (to.equals(current[0]) || to.isEmpty()) {
                    return;
                }
                if (current[0].isEmpty()) {
                    if (!valueField.getText().isEmpty()) {
                        listener.set(to, valueField.getText());
                    }
                } else {
                    listener.rename(current[0], to);
                }
                current[0] = to;
            }
        });
        nameField.addActionListener(e -> valueField.requestFocusInWindow());
        onChange(valueField, t -> {
            if (!filling && !current[0].isEmpty()) {
                listener.set(current[0], t);
            }
        });
        GridBagConstraints c = constraints(0, row, 1);
        c.weightx = 0;
        rows.add(nameField, c);
        c = constraints(1, row++, 1);
        rows.add(valueField, c);
        if (warning != null) {
            JLabel w = help(warning);
            w.setForeground(errorColor());
            addWide(w, 1);
        }
        return nameField;
    }

    // ----- layout -----------------------------------------------------------

    private void addRow(String name, boolean required, JComponent field, String helpText) {
        JLabel label = new JLabel(required ? name + " *" : name);
        label.setToolTipText(required ? "Required" : null);
        GridBagConstraints c = constraints(0, row, 1);
        c.weightx = 0;
        c.fill = GridBagConstraints.NONE;
        c.anchor = GridBagConstraints.WEST;
        rows.add(label, c);
        rows.add(field, constraints(1, row++, 1));
        if (helpText != null) {
            addWide(help(helpText), 1);
        }
    }

    private void addHeading(String text) {
        JLabel l = new JLabel(text);
        l.setFont(l.getFont().deriveFont(Font.BOLD));
        addWide(l);
    }

    private void addSpace() {
        addWide(Box.createVerticalStrut(8));
    }

    private void addWide(Component c) {
        addWide(c, 0);
    }

    private void addWide(Component c, int column) {
        GridBagConstraints g = constraints(column, row++, column == 0 ? 2 : 1);
        if (column == 1) {
            g.insets = new Insets(0, 8, 6, 0);
        }
        rows.add(c, g);
    }

    private static GridBagConstraints constraints(int x, int y, int width) {
        GridBagConstraints c = new GridBagConstraints();
        c.gridx = x;
        c.gridy = y;
        c.gridwidth = width;
        c.weightx = 1;
        c.fill = GridBagConstraints.HORIZONTAL;
        c.anchor = GridBagConstraints.NORTHWEST;
        c.insets = new Insets(3, x == 0 ? 0 : 8, 3, 0);
        return c;
    }

    private static JLabel help(String text) {
        JLabel l = new JLabel(text.isEmpty() ? "" : "<html>" + esc(text) + "</html>");
        l.setForeground(UIManager.getColor("Label.disabledForeground") == null ? Color.GRAY
                : UIManager.getColor("Label.disabledForeground"));
        l.setFont(l.getFont().deriveFont(l.getFont().getSize2D() - 1));
        return l;
    }

    private static JTextArea wrapped(String text) {
        JTextArea t = new JTextArea(text);
        t.setEditable(false);
        t.setLineWrap(true);
        t.setWrapStyleWord(true);
        t.setOpaque(false);
        t.setBorder(null);
        t.setFont(UIManager.getFont("Label.font"));
        return t;
    }

    static Color errorColor() {
        Color c = UIManager.getColor("Component.error.focusedBorderColor");
        return c == null ? new Color(0xC6, 0x28, 0x28) : c;
    }

    private static void onChange(JTextField field, Consumer<String> action) {
        field.getDocument().addDocumentListener(new DocumentListener() {
            public void insertUpdate(DocumentEvent e) {
                action.accept(field.getText());
            }

            public void removeUpdate(DocumentEvent e) {
                action.accept(field.getText());
            }

            public void changedUpdate(DocumentEvent e) {
                action.accept(field.getText());
            }
        });
    }

    private static String simple(String className) {
        return className.substring(className.lastIndexOf('.') + 1);
    }

    private static String capitalize(String s) {
        return s.isEmpty() ? s : Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }

    private static String esc(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }
}
