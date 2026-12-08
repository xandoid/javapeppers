package io.github.xandoid.javapeppers.aleppo.editor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * The config being edited: its document, the file it came from, whether it
 * has unsaved changes, and undo and redo. The editor's window shows it; this
 * class has no Swing in it, so it can be tested on its own.
 * <p>
 * Elements are named by path (see {@link ConfigDocument.Element#path()}).
 */
public final class EditorModel {

    /** What a change did, so a view can redraw only what it must. */
    public enum Change {
        /** A setting's value: the elements are as they were. */
        VALUE,
        /** Elements were added, removed or moved, or a class changed. */
        STRUCTURE,
        /** A different config: new, opened or undone to. */
        ALL
    }

    private ConfigDocument doc;
    private Path file;
    private String savedText;
    private final Deque<String> undo = new ArrayDeque<>();
    private final Deque<String> redo = new ArrayDeque<>();
    private final List<Consumer<Change>> listeners = new ArrayList<>();

    /** Typing into one setting makes one undo step, not one per key. */
    private String lastEditKey;
    private long lastEditTime;
    private static final long COALESCE_MS = 1500;

    private EditorModel(ConfigDocument doc, Path file) {
        this.doc = doc;
        this.file = file;
        this.savedText = file == null ? null : doc.text();
    }

    /** A new, unsaved config (see {@link FlowStructure#NEW_CONFIG}). */
    public static EditorModel newConfig() {
        try {
            return new EditorModel(ConfigDocument.parse(FlowStructure.NEW_CONFIG), null);
        } catch (ConfigDocument.ParseException e) {
            throw new IllegalStateException("the new-config template doesn't parse", e);
        }
    }

    /** A config read from a file (as UTF-8). */
    public static EditorModel open(Path file) throws IOException, ConfigDocument.ParseException {
        return new EditorModel(ConfigDocument.parse(Files.readString(file, StandardCharsets.UTF_8)), file);
    }

    public void addListener(Consumer<Change> listener) {
        listeners.add(listener);
    }

    private void changed(Change change) {
        listeners.forEach(l -> l.accept(change));
    }

    /** @return the document as it now stands */
    public ConfigDocument document() {
        return doc;
    }

    /** @return the text as it now stands */
    public String text() {
        return doc.text();
    }

    /** @return the file it was opened from or saved to, or null if it never has been */
    public Path file() {
        return file;
    }

    /** @return true if there are changes that aren't in the file (a new config always has) */
    public boolean isDirty() {
        return !doc.text().equals(savedText);
    }

    /** @return the element at that path, or null */
    public ConfigDocument.Element element(List<Integer> path) {
        return path == null ? null : doc.find(path);
    }

    // ----- changes ----------------------------------------------------------

    /**
     * Sets one of an element's settings. A blank value removes it (except
     * class, which is kept, as every component must have one).
     */
    public void setSetting(List<Integer> path, String name, String value) throws ConfigDocument.ParseException {
        ConfigDocument.Element e = required(path);
        String v = value == null ? "" : value;
        boolean remove = v.isEmpty() && !name.equals("class");
        if (Objects.equals(e.get(name), remove ? null : v)) {
            return;
        }
        String key = path + "/" + name;
        long now = System.currentTimeMillis();
        boolean coalesce = key.equals(lastEditKey) && now - lastEditTime < COALESCE_MS;
        String before = doc.text();
        if (remove) {
            doc.removeAttribute(e, name);
        } else {
            doc.setAttribute(e, name, v);
        }
        if (!coalesce) {
            pushUndo(before);
        }
        lastEditKey = key;
        lastEditTime = now;
        changed(name.equals("class") || name.equals("name") ? Change.STRUCTURE : Change.VALUE);
    }

    /**
     * Renames a setting, keeping its value. It moves to after the element's
     * last attribute. Does nothing if the new name is blank or already taken.
     */
    public void renameSetting(List<Integer> path, String from, String to) throws ConfigDocument.ParseException {
        ConfigDocument.Element e = required(path);
        String value = e.get(from);
        if (value == null || from.equals(to) || to.isBlank() || e.get(to) != null) {
            return;
        }
        edit(() -> {
            doc.removeAttribute(e, from);
            doc.setAttribute(doc.find(path), to, value);
        });
        changed(Change.VALUE);
    }

    /**
     * Adds a child element where it is best written (see
     * {@link FlowStructure#insertIndex}).
     *
     * @param className the class of a component, or null
     * @return the new element's path
     */
    public List<Integer> addChild(List<Integer> parentPath, String child, String className)
            throws ConfigDocument.ParseException {
        ConfigDocument.Element parent = required(parentPath);
        if (!FlowStructure.canAdd(parent, child)) {
            throw new IllegalArgumentException("<" + parent.name() + "> can't have another <" + child + ">");
        }
        int index = FlowStructure.insertIndex(parent, child);
        List<List<Integer>> result = new ArrayList<>();
        edit(() -> result.add(doc.addChild(parent, index, FlowStructure.template(child, className))));
        changed(Change.STRUCTURE);
        return result.get(0);
    }

    /** Removes an element (not the dataflow element). */
    public void remove(List<Integer> path) throws ConfigDocument.ParseException {
        ConfigDocument.Element e = required(path);
        edit(() -> doc.removeElement(e));
        changed(Change.STRUCTURE);
    }

    /**
     * Moves an element up (-1) or down (+1) among its parent's children.
     *
     * @return its new path (its old one if it can't move)
     */
    public List<Integer> move(List<Integer> path, int direction) throws ConfigDocument.ParseException {
        ConfigDocument.Element e = required(path);
        if (!canMove(path, direction)) {
            return path;
        }
        List<List<Integer>> result = new ArrayList<>();
        edit(() -> result.add(doc.moveElement(e, direction)));
        changed(Change.STRUCTURE);
        return result.get(0);
    }

    /** @return true if the element can move that way: it isn't the first (or last) of its parent's children */
    public boolean canMove(List<Integer> path, int direction) {
        if (path == null || path.isEmpty() || element(path) == null) {
            return false;
        }
        ConfigDocument.Element parent = doc.find(path.subList(0, path.size() - 1));
        int to = path.get(path.size() - 1) + direction;
        return to >= 0 && to < parent.children().size();
    }

    private interface Edit {
        void run() throws ConfigDocument.ParseException;
    }

    /** Makes a change as one undo step; if it fails, the document is put back. */
    private void edit(Edit change) throws ConfigDocument.ParseException {
        String before = doc.text();
        try {
            change.run();
        } catch (ConfigDocument.ParseException | RuntimeException ex) {
            doc = ConfigDocument.parse(before);
            throw ex;
        }
        pushUndo(before);
        lastEditKey = null;
    }

    private void pushUndo(String before) {
        undo.push(before);
        redo.clear();
    }

    private ConfigDocument.Element required(List<Integer> path) {
        ConfigDocument.Element e = element(path);
        if (e == null) {
            throw new IllegalArgumentException("there is no element at " + path);
        }
        return e;
    }

    // ----- undo -------------------------------------------------------------

    public boolean canUndo() {
        return !undo.isEmpty();
    }

    public boolean canRedo() {
        return !redo.isEmpty();
    }

    /** Takes back the last change. */
    public void undo() {
        if (canUndo()) {
            redo.push(doc.text());
            restore(undo.pop());
        }
    }

    /** Makes again the change last taken back. */
    public void redo() {
        if (canRedo()) {
            undo.push(doc.text());
            restore(redo.pop());
        }
    }

    private void restore(String text) {
        try {
            doc = ConfigDocument.parse(text);
        } catch (ConfigDocument.ParseException e) {
            throw new IllegalStateException("an undo step doesn't parse", e); // it did when it was saved
        }
        lastEditKey = null;
        changed(Change.ALL);
    }

    // ----- files ------------------------------------------------------------

    /** Saves to the file it came from. */
    public void save() throws IOException {
        if (file == null) {
            throw new IllegalStateException("it has no file yet: use saveAs");
        }
        saveAs(file);
    }

    /** Saves to {@code target}, which becomes its file. */
    public void saveAs(Path target) throws IOException {
        Files.writeString(target, doc.text(), StandardCharsets.UTF_8);
        file = target;
        savedText = doc.text();
        lastEditKey = null; // the next keystroke starts a new undo step
        changed(Change.VALUE);
    }
}
