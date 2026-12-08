package io.github.xandoid.javapeppers.aleppo.editor;

import io.github.xandoid.javapeppers.aleppo.process.ComponentCatalog;
import io.github.xandoid.javapeppers.aleppo.process.ConfigurationLoader;

import javax.swing.AbstractAction;
import javax.swing.Action;
import javax.swing.BorderFactory;
import javax.swing.ButtonGroup;
import javax.swing.DefaultListCellRenderer;
import javax.swing.DefaultListModel;
import javax.swing.JButton;
import javax.swing.JCheckBoxMenuItem;
import javax.swing.JComponent;
import javax.swing.JFileChooser;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JList;
import javax.swing.JMenu;
import javax.swing.JMenuBar;
import javax.swing.JMenuItem;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JPopupMenu;
import javax.swing.JRadioButtonMenuItem;
import javax.swing.JScrollPane;
import javax.swing.JSplitPane;
import javax.swing.JTextArea;
import javax.swing.JToolBar;
import javax.swing.JTree;
import javax.swing.KeyStroke;
import javax.swing.SwingUtilities;
import javax.swing.SwingWorker;
import javax.swing.Timer;
import javax.swing.UIManager;
import javax.swing.WindowConstants;
import javax.swing.filechooser.FileNameExtensionFilter;
import javax.swing.text.BadLocationException;
import javax.swing.text.DefaultHighlighter;
import javax.swing.tree.DefaultMutableTreeNode;
import javax.swing.tree.DefaultTreeCellRenderer;
import javax.swing.tree.DefaultTreeModel;
import javax.swing.tree.TreePath;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Dimension;
import java.awt.Font;
import java.awt.Rectangle;
import java.awt.Toolkit;
import java.awt.event.ActionEvent;
import java.awt.event.KeyEvent;
import java.awt.event.MouseAdapter;
import java.awt.event.MouseEvent;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.stream.Collectors;

/**
 * A window for building and editing dataflow configs: the flow as a tree,
 * a form for the selected element with a field for each of its settings,
 * the XML as it will be saved, and the problems ConfigurationLoader finds,
 * kept up to date as you edit.
 * <pre>
 * java -cp javapeppers.jar:... io.github.xandoid.javapeppers.aleppo.editor.FlowEditor
 *      [--dark] [--package com.example.flows]... [config.xml]
 * </pre>
 * {@code --package} adds your own components to those offered. With FlatLaf
 * on the classpath it uses its light or dark look; without, the system's.
 */
public final class FlowEditor extends JFrame {

    private static final long serialVersionUID = 1L;
    private static final String TITLE = "Dataflow Editor";
    private static final String FLAT_LIGHT = "com.formdev.flatlaf.FlatLightLaf";
    private static final String FLAT_DARK = "com.formdev.flatlaf.FlatDarkLaf";

    /** A tree node: an element's path and its label. */
    private record Node(List<Integer> path, String label) {
        @Override
        public String toString() {
            return label;
        }
    }

    private final transient ComponentCatalog catalog;
    private transient EditorModel model;
    private List<Integer> selected = List.of();
    private transient List<ConfigurationLoader.Problem> problems = List.of();

    private final DefaultTreeModel treeModel = new DefaultTreeModel(new DefaultMutableTreeNode());
    private final JTree tree = new JTree(treeModel);
    private final JPanel formHolder = new JPanel(new BorderLayout());
    private final JScrollPane formScroll = new JScrollPane(formHolder);
    private final JTextArea problemBanner = new JTextArea();
    private final JTextArea xml = new JTextArea();
    private final JSplitPane formAndXml;
    private final DefaultListModel<ConfigurationLoader.Problem> problemList = new DefaultListModel<>();
    private final JLabel status = new JLabel(" ");
    private final Timer checkTimer = new Timer(400, e -> runCheck());
    private transient SwingWorker<List<ConfigurationLoader.Problem>, Void> checking;

    /** Set while the tree is rebuilt, so restoring its selection isn't taken as a new one. */
    private boolean rebuildingTree;
    /** Set by changes after which the form must be rebuilt (not typing into it). */
    private boolean formStale;
    private int xmlDivider = -1;

    private final Action newAction = action("New", KeyEvent.VK_N, 0, e -> newConfig());
    private final Action openAction = action("Open…", KeyEvent.VK_O, 0, e -> open());
    private final Action saveAction = action("Save", KeyEvent.VK_S, 0, e -> save());
    private final Action saveAsAction = action("Save As…", KeyEvent.VK_S, KeyEvent.SHIFT_DOWN_MASK, e -> saveAs());
    private final Action undoAction = action("Undo", KeyEvent.VK_Z, 0, e -> {
        formStale = true;
        model.undo();
    });
    private final Action redoAction = action("Redo", KeyEvent.VK_Z, KeyEvent.SHIFT_DOWN_MASK, e -> {
        formStale = true;
        model.redo();
    });
    // No menu shortcut: Cmd+Backspace deletes text in a field. Delete or Backspace in the tree removes.
    private final Action removeAction = action("Remove", 0, 0, e -> removeSelected());
    private final Action upAction = action("Move Up", KeyEvent.VK_UP, KeyEvent.ALT_DOWN_MASK, e -> moveSelected(-1));
    private final Action downAction = action("Move Down", KeyEvent.VK_DOWN, KeyEvent.ALT_DOWN_MASK, e -> moveSelected(1));
    private final Action checkAction = action("Check Now", KeyEvent.VK_K, 0, e -> runCheck());
    private final JMenu addMenu = new JMenu("Add");
    private final JCheckBoxMenuItem showXml = new JCheckBoxMenuItem("Show XML", true);

    public FlowEditor(ComponentCatalog catalog, EditorModel model) {
        super(TITLE);
        this.catalog = catalog;
        checkTimer.setRepeats(false);

        // ---- the tree ----
        tree.setRootVisible(true);
        tree.setShowsRootHandles(true);
        tree.setCellRenderer(new ProblemRenderer());
        javax.swing.ToolTipManager.sharedInstance().registerComponent(tree);
        tree.addTreeSelectionListener(e -> {
            if (rebuildingTree) {
                return;
            }
            TreePath p = tree.getSelectionPath();
            if (p != null && ((DefaultMutableTreeNode) p.getLastPathComponent()).getUserObject() instanceof Node n) {
                select(n.path());
            }
        });
        tree.getInputMap(JComponent.WHEN_FOCUSED).put(KeyStroke.getKeyStroke(KeyEvent.VK_DELETE, 0), "remove");
        tree.getInputMap(JComponent.WHEN_FOCUSED).put(KeyStroke.getKeyStroke(KeyEvent.VK_BACK_SPACE, 0), "remove");
        tree.getActionMap().put("remove", removeAction);
        tree.addMouseListener(new MouseAdapter() {
            @Override
            public void mousePressed(MouseEvent e) {
                popup(e);
            }

            @Override
            public void mouseReleased(MouseEvent e) {
                popup(e);
            }

            private void popup(MouseEvent e) {
                if (e.isPopupTrigger()) {
                    int row = tree.getRowForLocation(e.getX(), e.getY());
                    if (row >= 0) {
                        tree.setSelectionRow(row);
                    }
                    JPopupMenu menu = new JPopupMenu();
                    fillAddMenu(menu);
                    menu.addSeparator();
                    menu.add(upAction);
                    menu.add(downAction);
                    menu.add(removeAction);
                    menu.show(tree, e.getX(), e.getY());
                }
            }
        });

        // ---- the form, with the selected element's problems above it ----
        problemBanner.setEditable(false);
        problemBanner.setLineWrap(true);
        problemBanner.setWrapStyleWord(true);
        problemBanner.setBorder(BorderFactory.createEmptyBorder(8, 14, 8, 14));
        problemBanner.setVisible(false);
        JPanel right = new JPanel(new BorderLayout());
        right.add(problemBanner, BorderLayout.NORTH);
        formScroll.setBorder(null);
        formScroll.getVerticalScrollBar().setUnitIncrement(16);
        right.add(formScroll, BorderLayout.CENTER);

        // ---- the XML ----
        xml.setEditable(false);
        xml.setFont(new Font(Font.MONOSPACED, Font.PLAIN, xml.getFont().getSize()));
        xml.setTabSize(4);
        JScrollPane xmlScroll = new JScrollPane(xml);
        xmlScroll.setBorder(BorderFactory.createTitledBorder("XML (as it will be saved)"));

        formAndXml = new JSplitPane(JSplitPane.VERTICAL_SPLIT, right, xmlScroll);
        formAndXml.setResizeWeight(0.6);
        formAndXml.setBorder(null);

        JScrollPane treeScroll = new JScrollPane(tree);
        treeScroll.setMinimumSize(new Dimension(200, 100));
        JSplitPane main = new JSplitPane(JSplitPane.HORIZONTAL_SPLIT, treeScroll, formAndXml);
        main.setDividerLocation(300);
        main.setBorder(null);

        // ---- problems ----
        JList<ConfigurationLoader.Problem> list = new JList<>(problemList);
        list.setCellRenderer(new DefaultListCellRenderer() {
            private static final long serialVersionUID = 1L;

            @Override
            public Component getListCellRendererComponent(JList<?> l, Object value, int index, boolean sel, boolean focus) {
                ConfigurationLoader.Problem p = (ConfigurationLoader.Problem) value;
                return super.getListCellRendererComponent(l, where(p.path()) + "   " + p.message(), index, sel, focus);
            }
        });
        list.addMouseListener(new MouseAdapter() {
            @Override
            public void mouseClicked(MouseEvent e) {
                ConfigurationLoader.Problem p = list.getSelectedValue();
                if (p != null && p.path() != null) {
                    select(p.path());
                    selectInTree(p.path());
                }
            }
        });
        JScrollPane problemScroll = new JScrollPane(list);
        problemScroll.setBorder(BorderFactory.createTitledBorder("Problems"));
        problemScroll.setPreferredSize(new Dimension(100, 130));
        JSplitPane all = new JSplitPane(JSplitPane.VERTICAL_SPLIT, main, problemScroll);
        all.setResizeWeight(1);
        all.setBorder(null);

        status.setBorder(BorderFactory.createEmptyBorder(3, 8, 3, 8));
        getContentPane().add(toolbar(), BorderLayout.NORTH);
        getContentPane().add(all, BorderLayout.CENTER);
        getContentPane().add(status, BorderLayout.SOUTH);
        setJMenuBar(menus());

        setDefaultCloseOperation(WindowConstants.DO_NOTHING_ON_CLOSE);
        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosing(WindowEvent e) {
                if (canDiscard()) {
                    dispose();
                }
            }
        });
        setSize(1200, 820);
        setLocationRelativeTo(null);
        load(model);
    }

    // ----- the config -------------------------------------------------------

    private void load(EditorModel m) {
        model = m;
        model.addListener(this::changed);
        selected = List.of();
        formStale = true;
        changed(EditorModel.Change.ALL);
    }

    private void changed(EditorModel.Change change) {
        if (change != EditorModel.Change.VALUE) {
            rebuildTree();
        }
        if (model.element(selected) == null) {
            selected = List.of();
            formStale = true;
        }
        if (change == EditorModel.Change.ALL || formStale) {
            formStale = false;
            showForm();
        }
        showXml();
        updateTitle();
        updateActions();
        status.setText("Checking…");
        checkTimer.restart();
    }

    private void select(List<Integer> path) {
        if (path.equals(selected) || model.element(path) == null) {
            return;
        }
        selected = path;
        showForm();
        highlightXml();
        showProblemsOfSelection();
        updateActions();
    }

    private void showForm() {
        ConfigDocument.Element e = model.element(selected);
        formHolder.removeAll();
        if (e != null) {
            formHolder.add(new SettingsForm(e, catalog, List.of(), new SettingsForm.Listener() {
                @Override
                public void set(String name, String value) {
                    edit(() -> model.setSetting(selected, name, value));
                }

                @Override
                public void rename(String from, String to) {
                    edit(() -> model.renameSetting(selected, from, to));
                }

                @Override
                public void classChosen(String className) {
                    // After the combo box's event: the form it is in is replaced.
                    SwingUtilities.invokeLater(() -> {
                        formStale = true;
                        edit(() -> model.setSetting(selected, "class", className));
                    });
                }
            }), BorderLayout.NORTH);
        }
        formHolder.revalidate();
        formHolder.repaint();
        SwingUtilities.invokeLater(() -> formScroll.getVerticalScrollBar().setValue(0));
        showProblemsOfSelection();
    }

    private void rebuildTree() {
        rebuildingTree = true;
        try {
            DefaultMutableTreeNode root = node(model.document().root());
            treeModel.setRoot(root);
            for (int i = 0; i < tree.getRowCount(); i++) {
                tree.expandRow(i);
            }
            selectInTree(selected);
        } finally {
            rebuildingTree = false;
        }
    }

    private static DefaultMutableTreeNode node(ConfigDocument.Element e) {
        DefaultMutableTreeNode n = new DefaultMutableTreeNode(new Node(e.path(), FlowStructure.label(e)));
        for (ConfigDocument.Element c : e.children()) {
            n.add(node(c));
        }
        return n;
    }

    private void selectInTree(List<Integer> path) {
        DefaultMutableTreeNode n = (DefaultMutableTreeNode) treeModel.getRoot();
        for (int i : path) {
            if (i >= n.getChildCount()) {
                return;
            }
            n = (DefaultMutableTreeNode) n.getChildAt(i);
        }
        TreePath tp = new TreePath(n.getPath());
        tree.setSelectionPath(tp);
        tree.scrollPathToVisible(tp);
    }

    private void showXml() {
        int scroll = xml.getParent() == null ? 0 : ((JComponent) xml.getParent()).getVisibleRect().y;
        xml.setText(model.text());
        highlightXml();
        SwingUtilities.invokeLater(() -> xml.scrollRectToVisible(new Rectangle(0, scroll, 1, 1)));
    }

    private void highlightXml() {
        xml.getHighlighter().removeAllHighlights();
        ConfigDocument.Element e = model.element(selected);
        if (e == null) {
            return;
        }
        try {
            Color c = UIManager.getColor("TextArea.selectionBackground");
            xml.getHighlighter().addHighlight(e.start(), e.startTagEnd(),
                    new DefaultHighlighter.DefaultHighlightPainter(c == null ? new Color(0xCC, 0xE0, 0xFF) : c));
            java.awt.geom.Rectangle2D view = xml.modelToView2D(e.start());
            if (view == null) {
                return; // not laid out yet (the window is still opening)
            }
            Rectangle r = view.getBounds();
            xml.scrollRectToVisible(new Rectangle(0, Math.max(0, r.y - 40), 1, r.height + 80));
        } catch (BadLocationException ex) {
            // the text has just changed; the next update highlights it
        }
    }

    private interface Change {
        void run() throws ConfigDocument.ParseException;
    }

    private void edit(Change change) {
        try {
            change.run();
        } catch (ConfigDocument.ParseException | RuntimeException ex) {
            JOptionPane.showMessageDialog(this, ex.getMessage(), "Can't make that change", JOptionPane.ERROR_MESSAGE);
        } finally {
            // A change that rebuilt the form has used this up; one that changed
            // nothing mustn't leave it set, or typing would rebuild the form.
            formStale = false;
        }
    }

    // ----- structure ----------------------------------------------------------

    private void fillAddMenu(JComponent menu) {
        ConfigDocument.Element e = model.element(selected);
        boolean any = false;
        if (e != null) {
            for (FlowStructure.Child child : FlowStructure.children(e.name())) {
                if (!FlowStructure.canAdd(e, child.element())) {
                    continue;
                }
                any = true;
                String name = child.element();
                if (FlowStructure.isComponent(name) && !name.equals("connector") && !name.equals("source")) {
                    JMenu sub = new JMenu(name);
                    for (ComponentCatalog.Component c : catalog.components()) {
                        if (c.elements().contains(name)) {
                            JMenuItem item = new JMenuItem(c.simpleName());
                            item.setToolTipText(c.className());
                            item.addActionListener(a -> addElement(name, c.className()));
                            sub.add(item);
                        }
                    }
                    if (sub.getItemCount() > 0) {
                        sub.addSeparator();
                    }
                    JMenuItem other = new JMenuItem("Another class…");
                    other.addActionListener(a -> addElement(name, ""));
                    sub.add(other);
                    menu.add(sub);
                } else {
                    JMenuItem item = new JMenuItem(name);
                    item.addActionListener(a -> addElement(name, null));
                    menu.add(item);
                }
            }
        }
        if (!any) {
            JMenuItem none = new JMenuItem("Nothing can be added here");
            none.setEnabled(false);
            menu.add(none);
        }
    }

    private void addElement(String child, String className) {
        edit(() -> {
            formStale = true;
            List<Integer> path = model.addChild(selected, child, className);
            selected = path;
            formStale = true;
            changed(EditorModel.Change.STRUCTURE); // to select and show the new element
        });
    }

    private void removeSelected() {
        if (selected.isEmpty()) {
            return;
        }
        List<Integer> parent = selected.subList(0, selected.size() - 1);
        List<Integer> gone = selected;
        selected = List.copyOf(parent);
        formStale = true;
        edit(() -> model.remove(gone));
    }

    private void moveSelected(int direction) {
        if (!model.canMove(selected, direction)) {
            return;
        }
        List<Integer> from = selected;
        List<Integer> to = new ArrayList<>(from);
        to.set(to.size() - 1, from.get(from.size() - 1) + direction);
        selected = List.copyOf(to);
        formStale = true;
        edit(() -> model.move(from, direction));
    }

    // ----- checking ---------------------------------------------------------

    private void runCheck() {
        if (checking != null) {
            checking.cancel(false);
        }
        String text = model.text();
        checking = new SwingWorker<>() {
            @Override
            protected List<ConfigurationLoader.Problem> doInBackground() {
                return ConfigurationLoader.check(text);
            }

            @Override
            protected void done() {
                if (isCancelled() || !text.equals(model.text())) {
                    return; // changed since: another check is coming
                }
                try {
                    problems = get();
                } catch (Exception ex) {
                    problems = List.of(new ConfigurationLoader.Problem(null, "The check failed: " + ex));
                }
                problemList.clear();
                problems.forEach(problemList::addElement);
                status.setText(problems.isEmpty() ? "No problems found."
                        : problems.size() + (problems.size() == 1 ? " problem." : " problems."));
                tree.repaint();
                showProblemsOfSelection();
            }
        };
        checking.execute();
    }

    private List<String> problemsAt(List<Integer> path) {
        return problems.stream().filter(p -> path.equals(p.path())).map(ConfigurationLoader.Problem::message)
                .collect(Collectors.toList());
    }

    private void showProblemsOfSelection() {
        List<String> mine = problemsAt(selected);
        problemBanner.setText(String.join("\n", mine));
        problemBanner.setForeground(SettingsForm.errorColor());
        problemBanner.setVisible(!mine.isEmpty());
    }

    private String where(List<Integer> path) {
        if (path == null) {
            return "";
        }
        ConfigDocument.Element e = model.element(path);
        return e == null ? "" : FlowStructure.label(e) + ":";
    }

    /** Elements with problems are shown in the error color, with the problems as a tooltip. */
    private final class ProblemRenderer extends DefaultTreeCellRenderer {
        private static final long serialVersionUID = 1L;

        @Override
        public Component getTreeCellRendererComponent(JTree t, Object value, boolean sel, boolean expanded,
                                                      boolean leaf, int row, boolean focus) {
            Component c = super.getTreeCellRendererComponent(t, value, sel, expanded, leaf, row, focus);
            setIcon(null);
            setToolTipText(null);
            if (((DefaultMutableTreeNode) value).getUserObject() instanceof Node n) {
                List<String> mine = problemsAt(n.path());
                if (!mine.isEmpty()) {
                    if (!sel) {
                        setForeground(SettingsForm.errorColor());
                    }
                    setText(n.label() + "  ⚠");
                    setToolTipText("<html>" + mine.stream().map(FlowEditor::esc).collect(Collectors.joining("<br>")) + "</html>");
                }
            }
            return c;
        }
    }

    // ----- files ------------------------------------------------------------

    private void newConfig() {
        if (canDiscard()) {
            load(EditorModel.newConfig());
        }
    }

    private void open() {
        if (!canDiscard()) {
            return;
        }
        JFileChooser chooser = chooser();
        if (chooser.showOpenDialog(this) == JFileChooser.APPROVE_OPTION) {
            openFile(chooser.getSelectedFile().toPath());
        }
    }

    private void openFile(Path file) {
        try {
            load(EditorModel.open(file));
        } catch (ConfigDocument.ParseException ex) {
            JOptionPane.showMessageDialog(this, file.getFileName() + " isn't XML the editor can read:\n" + ex.getMessage(),
                    "Can't open " + file.getFileName(), JOptionPane.ERROR_MESSAGE);
        } catch (IOException ex) {
            JOptionPane.showMessageDialog(this, ex.toString(), "Can't open " + file.getFileName(), JOptionPane.ERROR_MESSAGE);
        }
    }

    /** @return false if it couldn't be saved or the user cancelled */
    private boolean save() {
        if (model.file() == null) {
            return saveAs();
        }
        try {
            model.save();
            return true;
        } catch (IOException ex) {
            JOptionPane.showMessageDialog(this, ex.toString(), "Can't save", JOptionPane.ERROR_MESSAGE);
            return false;
        }
    }

    private boolean saveAs() {
        JFileChooser chooser = chooser();
        if (model.file() != null) {
            chooser.setSelectedFile(model.file().toFile());
        }
        if (chooser.showSaveDialog(this) != JFileChooser.APPROVE_OPTION) {
            return false;
        }
        File f = chooser.getSelectedFile();
        if (!f.getName().contains(".")) {
            f = new File(f.getPath() + ".xml");
        }
        if (f.exists() && !f.toPath().equals(model.file()) && JOptionPane.showConfirmDialog(this,
                f.getName() + " already exists. Replace it?", "Replace?", JOptionPane.OK_CANCEL_OPTION)
                != JOptionPane.OK_OPTION) {
            return false;
        }
        try {
            model.saveAs(f.toPath());
            return true;
        } catch (IOException ex) {
            JOptionPane.showMessageDialog(this, ex.toString(), "Can't save", JOptionPane.ERROR_MESSAGE);
            return false;
        }
    }

    /** @return true if there are no unsaved changes, or they were saved or may be discarded */
    private boolean canDiscard() {
        if (model == null || !model.isDirty()) {
            return true;
        }
        String name = model.file() == null ? "the new config" : model.file().getFileName().toString();
        int answer = JOptionPane.showOptionDialog(this, "Save the changes to " + name + "?", "Unsaved changes",
                JOptionPane.YES_NO_CANCEL_OPTION, JOptionPane.WARNING_MESSAGE, null,
                new String[]{"Save", "Don't Save", "Cancel"}, "Save");
        return switch (answer) {
            case 0 -> save();
            case 1 -> true;
            default -> false;
        };
    }

    private JFileChooser chooser() {
        JFileChooser chooser = new JFileChooser(model.file() == null ? null : model.file().getParent().toFile());
        chooser.setFileFilter(new FileNameExtensionFilter("Dataflow configs (*.xml)", "xml"));
        return chooser;
    }

    private void updateTitle() {
        String name = model.file() == null ? "Untitled" : model.file().getFileName().toString();
        setTitle((model.isDirty() ? "• " : "") + name + " — " + TITLE);
        getRootPane().putClientProperty("Window.documentModified", model.isDirty());
        if (model.file() != null) {
            getRootPane().putClientProperty("Window.documentFile", model.file().toFile());
        }
    }

    // ----- menus and actions ------------------------------------------------

    private void updateActions() {
        undoAction.setEnabled(model.canUndo());
        redoAction.setEnabled(model.canRedo());
        removeAction.setEnabled(!selected.isEmpty());
        upAction.setEnabled(model.canMove(selected, -1));
        downAction.setEnabled(model.canMove(selected, 1));
        addMenu.removeAll();
        fillAddMenu(addMenu);
    }

    private JMenuBar menus() {
        JMenuBar bar = new JMenuBar();
        JMenu file = new JMenu("File");
        file.add(newAction);
        file.add(openAction);
        file.addSeparator();
        file.add(saveAction);
        file.add(saveAsAction);
        bar.add(file);

        JMenu edit = new JMenu("Edit");
        edit.add(undoAction);
        edit.add(redoAction);
        edit.addSeparator();
        edit.add(addMenu);
        edit.add(removeAction);
        edit.add(upAction);
        edit.add(downAction);
        bar.add(edit);

        JMenu view = new JMenu("View");
        showXml.addActionListener(e -> toggleXml(showXml.isSelected()));
        view.add(showXml);
        view.addSeparator();
        ButtonGroup themes = new ButtonGroup();
        for (String[] theme : new String[][]{{"Light", FLAT_LIGHT}, {"Dark", FLAT_DARK}}) {
            JRadioButtonMenuItem item = new JRadioButtonMenuItem(theme[0]);
            item.setSelected(UIManager.getLookAndFeel().getClass().getName().equals(theme[1]));
            item.setEnabled(isAvailable(theme[1]));
            item.addActionListener(e -> setTheme(theme[1]));
            themes.add(item);
            view.add(item);
        }
        if (!isAvailable(FLAT_LIGHT)) {
            JMenuItem note = new JMenuItem("(Themes need FlatLaf on the classpath)");
            note.setEnabled(false);
            view.add(note);
        }
        bar.add(view);

        JMenu tools = new JMenu("Tools");
        tools.add(checkAction);
        bar.add(tools);
        return bar;
    }

    private JToolBar toolbar() {
        JToolBar bar = new JToolBar();
        bar.setFloatable(false);
        bar.add(newAction);
        bar.add(openAction);
        bar.add(saveAction);
        bar.addSeparator();
        JButton add = new JButton("Add ▾");
        add.setFocusable(false);
        add.addActionListener(e -> {
            JPopupMenu menu = new JPopupMenu();
            fillAddMenu(menu);
            menu.show(add, 0, add.getHeight());
        });
        bar.add(add);
        bar.add(removeAction);
        bar.add(upAction);
        bar.add(downAction);
        bar.addSeparator();
        bar.add(undoAction);
        bar.add(redoAction);
        bar.addSeparator();
        bar.add(checkAction);
        for (Component c : bar.getComponents()) {
            c.setFocusable(false); // keep focus (and pending typing) where it is
        }
        return bar;
    }

    private void toggleXml(boolean show) {
        Component bottom = formAndXml.getBottomComponent();
        if (show) {
            bottom.setVisible(true);
            formAndXml.setDividerLocation(xmlDivider > 0 ? xmlDivider : (int) (formAndXml.getHeight() * 0.6));
        } else {
            xmlDivider = formAndXml.getDividerLocation();
            bottom.setVisible(false);
        }
    }

    private void setTheme(String lookAndFeel) {
        try {
            UIManager.setLookAndFeel(lookAndFeel);
            SwingUtilities.updateComponentTreeUI(this);
            showForm(); // its colors come from the look
        } catch (ReflectiveOperationException | javax.swing.UnsupportedLookAndFeelException ex) {
            JOptionPane.showMessageDialog(this, ex.toString(), "Can't change the theme", JOptionPane.ERROR_MESSAGE);
        }
    }

    private static Action action(String name, int key, int modifiers, java.util.function.Consumer<ActionEvent> run) {
        Action a = new AbstractAction(name) {
            private static final long serialVersionUID = 1L;

            @Override
            public void actionPerformed(ActionEvent e) {
                run.accept(e);
            }
        };
        if (key != 0) {
            int mask = key == KeyEvent.VK_UP || key == KeyEvent.VK_DOWN ? 0
                    : Toolkit.getDefaultToolkit().getMenuShortcutKeyMaskEx();
            a.putValue(Action.ACCELERATOR_KEY, KeyStroke.getKeyStroke(key, mask | modifiers));
        }
        return a;
    }

    private static boolean isAvailable(String className) {
        try {
            Class.forName(className, false, FlowEditor.class.getClassLoader());
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private static String esc(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;");
    }

    // ----- starting ---------------------------------------------------------

    public static void main(String[] args) {
        boolean dark = false;
        List<String> packages = new ArrayList<>(List.of(ComponentCatalog.LIBRARY_PACKAGE));
        Path file = null;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--dark" -> dark = true;
                case "--package" -> {
                    if (i + 1 < args.length) {
                        packages.add(args[++i]);
                    }
                }
                default -> file = Path.of(args[i]);
            }
        }
        // FlatLaf's optional native library only adds window-decoration extras, and
        // loading it makes newer JDKs print a warning about native access.
        if (System.getProperty("flatlaf.useNativeLibrary") == null) {
            System.setProperty("flatlaf.useNativeLibrary", "false");
        }
        System.setProperty("apple.laf.useScreenMenuBar", "true");
        System.setProperty("apple.awt.application.name", TITLE);
        try {
            UIManager.setLookAndFeel(isAvailable(FLAT_LIGHT) ? (dark ? FLAT_DARK : FLAT_LIGHT)
                    : UIManager.getSystemLookAndFeelClassName());
        } catch (ReflectiveOperationException | javax.swing.UnsupportedLookAndFeelException e) {
            // keep the default look
        }
        ComponentCatalog catalog = ComponentCatalog.build(packages, FlowEditor.class.getClassLoader());
        Path start = file;
        SwingUtilities.invokeLater(() -> {
            EditorModel model = EditorModel.newConfig();
            FlowEditor editor = new FlowEditor(catalog, model);
            editor.setVisible(true);
            if (start != null) {
                if (Files.exists(start)) {
                    editor.openFile(start);
                } else {
                    JOptionPane.showMessageDialog(editor, start + " doesn't exist.", "Can't open", JOptionPane.ERROR_MESSAGE);
                }
            }
        });
    }

    /** For tests: the tree's labels, depth-first. */
    List<String> treeLabels() {
        List<String> labels = new ArrayList<>();
        Enumeration<javax.swing.tree.TreeNode> e = ((DefaultMutableTreeNode) treeModel.getRoot()).depthFirstEnumeration();
        while (e.hasMoreElements()) {
            labels.add(String.valueOf(((DefaultMutableTreeNode) e.nextElement()).getUserObject()));
        }
        return labels;
    }
}
