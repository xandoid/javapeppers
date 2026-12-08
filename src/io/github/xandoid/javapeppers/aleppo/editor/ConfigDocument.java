package io.github.xandoid.javapeppers.aleppo.editor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A dataflow config as text, with its elements, that can be changed without
 * disturbing the rest of the file. Each change rewrites only the text it
 * touches (an attribute's value, one element), so comments, attribute order,
 * quoting, blank lines and indentation elsewhere stay exactly as they were.
 * <p>
 * Elements are handed out as {@link Element}s, which describe the text as it
 * was when they were taken. After a change, the document is read again: take
 * elements afresh (by {@link #find(List)} with a {@link Element#path()}).
 * <p>
 * It reads the XML a config uses: elements, attributes, comments, the XML
 * declaration and other processing instructions, CDATA and character
 * references. A DOCTYPE is refused (configs don't use one, and the loader
 * doesn't allow them either).
 */
public final class ConfigDocument {

    /** The text can't be read as XML. */
    public static final class ParseException extends Exception {
        private static final long serialVersionUID = 1L;
        private final int line;

        ParseException(String message, int line) {
            super("line " + line + ": " + message);
            this.line = line;
        }

        /** @return the line (from 1) where the problem is */
        public int line() {
            return line;
        }
    }

    /** One attribute, as written. */
    public record Attribute(String name, String value, int start, int valueStart, int valueEnd, char quote) {
    }

    /**
     * One element, as it was when the document was last read.
     *
     * @param name        its tag name
     * @param attributes  its attributes in the order written
     * @param children    its child elements
     * @param path        the index of each element on the way down from the root
     * @param start       where its start tag begins
     * @param startTagEnd just after its start tag's {@code >}
     * @param end         just after its end tag (or its start tag, if empty)
     * @param selfClosing true if written as {@code <name .../>}
     */
    public record Element(String name, List<Attribute> attributes, List<Element> children, List<Integer> path,
                          int start, int startTagEnd, int end, boolean selfClosing) {

        /** @return the attribute's value, or null if it isn't there */
        public String get(String attribute) {
            Attribute a = attribute(attribute);
            return a == null ? null : a.value();
        }

        /** @return the attribute of that name, or null */
        public Attribute attribute(String attribute) {
            for (Attribute a : attributes) {
                if (a.name().equals(attribute)) {
                    return a;
                }
            }
            return null;
        }

        /** @return the attributes' values by name, in the order written */
        public Map<String, String> values() {
            Map<String, String> m = new LinkedHashMap<>();
            attributes.forEach(a -> m.put(a.name(), a.value()));
            return m;
        }

        /** @return the child elements with that name */
        public List<Element> children(String childName) {
            return children.stream().filter(c -> c.name().equals(childName)).toList();
        }
    }

    private String text;
    private Element root;

    private ConfigDocument(String text) throws ParseException {
        this.text = text;
        this.root = new Parser(text).parse();
    }

    /** Reads a config's text. */
    public static ConfigDocument parse(String text) throws ParseException {
        return new ConfigDocument(text);
    }

    /** @return the whole text, with every change made so far */
    public String text() {
        return text;
    }

    /** @return the root element, as the text now stands */
    public Element root() {
        return root;
    }

    /** @return the element at that path (see {@link Element#path()}), or null if there is none */
    public Element find(List<Integer> path) {
        Element e = root;
        for (int i : path) {
            if (i < 0 || i >= e.children().size()) {
                return null;
            }
            e = e.children().get(i);
        }
        return e;
    }

    // ----- changes ----------------------------------------------------------

    /**
     * Sets an attribute: an existing one keeps its place and quotes and only
     * its value changes; a new one is added after the element's last attribute.
     */
    public void setAttribute(Element e, String name, String value) throws ParseException {
        Attribute a = current(e).attribute(name);
        if (a != null) {
            replace(a.valueStart(), a.valueEnd(), escape(value, a.quote()));
            return;
        }
        Element c = current(e);
        int at = c.attributes().isEmpty() ? c.start() + 1 + c.name().length()
                : c.attributes().get(c.attributes().size() - 1).valueEnd() + 1;
        replace(at, at, " " + name + "=\"" + escape(value, '"') + "\"");
    }

    /** Removes an attribute, with the space before it. Does nothing if it isn't there. */
    public void removeAttribute(Element e, String name) throws ParseException {
        Attribute a = current(e).attribute(name);
        if (a == null) {
            return;
        }
        int from = a.start();
        while (from > 0 && Character.isWhitespace(text.charAt(from - 1))) {
            from--;
        }
        replace(from, a.valueEnd() + 1, "");
    }

    /**
     * Adds a child element, written as {@code xml} (one element, on one or more
     * lines), at {@code index} among the parent's child elements (its number of
     * children to add it last). It is indented one step deeper than the parent;
     * tabs at the start of its lines become this document's indent step.
     *
     * @return the new element's path
     */
    public List<Integer> addChild(Element parent, int index, String xml) throws ParseException {
        Element p = current(parent);
        if (index < 0 || index > p.children().size()) {
            throw new IndexOutOfBoundsException("index " + index + " of " + p.children().size());
        }
        String parentIndent = indentOf(p.start());
        String childIndent = parentIndent + indentUnit();
        // A tab at the start of a line in xml is one indent step of this document.
        String block = indentLines(xml.strip(), childIndent, indentUnit());
        if (p.selfClosing()) {
            // <x a="1"/>  ->  <x a="1">\n    child\n</x>
            int slash = p.startTagEnd() - 2;
            int from = slash;
            while (Character.isWhitespace(text.charAt(from - 1))) {
                from--;
            }
            replace(from, p.startTagEnd(), ">\n" + block + "\n" + parentIndent + "</" + p.name() + ">");
        } else if (index < p.children().size()) {
            Element before = p.children().get(index);
            int lineStart = lineStart(before.start());
            if (onlySpaceBetween(lineStart, before.start())) {
                replace(lineStart, lineStart, block + "\n");
            } else {
                replace(before.start(), before.start(), block.strip() + " ");
            }
        } else {
            int closeTag = text.lastIndexOf("</", p.end() - 1);
            int lineStart = lineStart(closeTag);
            if (onlySpaceBetween(lineStart, closeTag) && lineStart > p.startTagEnd()) {
                replace(lineStart, lineStart, block + "\n");
            } else {
                // <x></x> or content on the same line as </x>
                replace(closeTag, closeTag, "\n" + block + "\n" + parentIndent);
            }
        }
        List<Integer> path = new ArrayList<>(p.path());
        path.add(index);
        return path;
    }

    /**
     * Removes an element. If it has its lines to itself, the lines go too, so
     * no blank line is left behind.
     */
    public void removeElement(Element e) throws ParseException {
        Element c = current(e);
        if (c.path().isEmpty()) {
            throw new IllegalArgumentException("the root element can't be removed");
        }
        int[] span = lineSpan(c);
        replace(span[0], span[1], "");
    }

    /**
     * Moves an element one place up (-1) or down (+1) among its parent's child
     * elements, taking its lines with it.
     *
     * @return its new path, or its old one if it can't move that way
     */
    public List<Integer> moveElement(Element e, int direction) throws ParseException {
        Element c = current(e);
        if (c.path().isEmpty() || (direction != -1 && direction != 1)) {
            return c.path();
        }
        List<Integer> parentPath = c.path().subList(0, c.path().size() - 1);
        Element parent = find(parentPath);
        int i = c.path().get(c.path().size() - 1);
        int j = i + direction;
        if (j < 0 || j >= parent.children().size()) {
            return c.path();
        }
        Element a = parent.children().get(Math.min(i, j));
        Element b = parent.children().get(Math.max(i, j));
        int[] sa = lineSpan(a);
        int[] sb = lineSpan(b);
        if (sa[1] > sb[0]) {
            throw new IllegalStateException("elements overlap");
        }
        String ta = text.substring(sa[0], sa[1]);
        String between = text.substring(sa[1], sb[0]);
        String tb = text.substring(sb[0], sb[1]);
        replace(sa[0], sb[1], tb + between + ta);
        List<Integer> path = new ArrayList<>(parentPath);
        path.add(j);
        return path;
    }

    // ----- helpers ----------------------------------------------------------

    /** The element as the text now stands (an old handle's path, read again). */
    private Element current(Element e) {
        Element c = find(e.path());
        if (c == null || !c.name().equals(e.name())) {
            throw new IllegalArgumentException("<" + e.name() + "> is no longer at " + e.path());
        }
        return c;
    }

    private void replace(int from, int to, String with) throws ParseException {
        String changed = text.substring(0, from) + with + text.substring(to);
        Element reread = new Parser(changed).parse(); // throws, leaving the document as it was
        text = changed;
        root = reread;
    }

    /** The element's text, with its whole lines if nothing else is on them. */
    private int[] lineSpan(Element e) {
        int from = lineStart(e.start());
        int to = e.end();
        int eol = to;
        while (eol < text.length() && (text.charAt(eol) == ' ' || text.charAt(eol) == '\t')) {
            eol++;
        }
        boolean ownLines = onlySpaceBetween(from, e.start())
                && (eol == text.length() || text.charAt(eol) == '\n' || text.charAt(eol) == '\r');
        if (!ownLines) {
            return new int[]{e.start(), e.end()};
        }
        if (eol < text.length() && text.charAt(eol) == '\r') {
            eol++;
        }
        if (eol < text.length() && text.charAt(eol) == '\n') {
            eol++;
        }
        return new int[]{from, eol};
    }

    private int lineStart(int at) {
        int i = at;
        while (i > 0 && text.charAt(i - 1) != '\n') {
            i--;
        }
        return i;
    }

    private boolean onlySpaceBetween(int from, int to) {
        for (int i = from; i < to; i++) {
            if (text.charAt(i) != ' ' && text.charAt(i) != '\t') {
                return false;
            }
        }
        return true;
    }

    private String indentOf(int at) {
        int s = lineStart(at);
        int i = s;
        while (i < text.length() && (text.charAt(i) == ' ' || text.charAt(i) == '\t')) {
            i++;
        }
        return text.substring(s, i);
    }

    /** The document's indent step: how much deeper the root's first child is, or four spaces. */
    private String indentUnit() {
        String rootIndent = indentOf(root.start());
        for (Element c : root.children()) {
            String indent = indentOf(c.start());
            if (onlySpaceBetween(lineStart(c.start()), c.start()) && indent.startsWith(rootIndent)
                    && indent.length() > rootIndent.length()) {
                return indent.substring(rootIndent.length());
            }
        }
        return "    ";
    }

    private static String indentLines(String xml, String indent, String unit) {
        StringBuilder sb = new StringBuilder();
        String[] lines = xml.split("\n", -1);
        for (int i = 0; i < lines.length; i++) {
            if (i > 0) {
                sb.append('\n');
            }
            String line = lines[i].stripTrailing();
            int tabs = 0;
            while (tabs < line.length() && line.charAt(tabs) == '\t') {
                tabs++;
            }
            if (!line.isBlank()) {
                sb.append(indent).append(unit.repeat(tabs)).append(line.substring(tabs));
            }
        }
        return sb.toString();
    }

    /** An attribute value, escaped for the given quote character. */
    public static String escape(String value, char quote) {
        StringBuilder sb = new StringBuilder();
        for (char ch : value.toCharArray()) {
            switch (ch) {
                case '&' -> sb.append("&amp;");
                case '<' -> sb.append("&lt;");
                case '"' -> sb.append(quote == '"' ? "&quot;" : "\"");
                case '\'' -> sb.append(quote == '\'' ? "&apos;" : "'");
                case '\n' -> sb.append("&#10;");
                case '\r' -> sb.append("&#13;");
                case '\t' -> sb.append("&#9;");
                default -> sb.append(ch);
            }
        }
        return sb.toString();
    }

    // ----- reading ----------------------------------------------------------

    private static final class Parser {
        private final String s;
        private int i;

        Parser(String s) {
            this.s = s;
        }

        Element parse() throws ParseException {
            Element root = null;
            while (true) {
                skipMisc();
                if (i >= s.length()) {
                    break;
                }
                if (root != null) {
                    throw error("only one root element is allowed");
                }
                if (s.charAt(i) != '<') {
                    throw error("text outside the root element");
                }
                root = element(List.of());
            }
            if (root == null) {
                throw error("there is no root element");
            }
            return root;
        }

        /** Spaces, comments and processing instructions between elements. */
        private void skipMisc() throws ParseException {
            while (i < s.length()) {
                if (Character.isWhitespace(s.charAt(i))) {
                    i++;
                } else if (s.startsWith("<!--", i)) {
                    comment();
                } else if (s.startsWith("<?", i)) {
                    pi();
                } else if (s.startsWith("<!DOCTYPE", i)) {
                    throw error("a DOCTYPE isn't allowed in a config");
                } else {
                    return;
                }
            }
        }

        private void comment() throws ParseException {
            int end = s.indexOf("-->", i + 4);
            if (end < 0) {
                throw error("a comment is never closed");
            }
            i = end + 3;
        }

        private void pi() throws ParseException {
            int end = s.indexOf("?>", i + 2);
            if (end < 0) {
                throw error("a <? ... ?> is never closed");
            }
            i = end + 2;
        }

        private Element element(List<Integer> path) throws ParseException {
            int start = i;
            i++; // <
            String name = name("an element name");
            List<Attribute> attributes = new ArrayList<>();
            while (true) {
                boolean space = skipSpace();
                if (i >= s.length()) {
                    throw error("<" + name + "> is never closed", start);
                }
                char ch = s.charAt(i);
                if (ch == '>' || s.startsWith("/>", i)) {
                    break;
                }
                if (!space) {
                    throw error("attributes of <" + name + "> must be separated by spaces");
                }
                int aStart = i;
                String aName = name("an attribute name");
                skipSpace();
                if (i >= s.length() || s.charAt(i) != '=') {
                    throw error("attribute " + aName + " of <" + name + "> has no value");
                }
                i++;
                skipSpace();
                if (i >= s.length() || (s.charAt(i) != '"' && s.charAt(i) != '\'')) {
                    throw error("the value of " + aName + " must be in quotes");
                }
                char quote = s.charAt(i);
                int vStart = ++i;
                int vEnd = s.indexOf(quote, vStart);
                if (vEnd < 0) {
                    throw error("the value of " + aName + " is never closed", aStart);
                }
                String raw = s.substring(vStart, vEnd);
                if (raw.indexOf('<') >= 0) {
                    throw error("the value of " + aName + " contains <; write it as &lt;", aStart);
                }
                for (Attribute a : attributes) {
                    if (a.name().equals(aName)) {
                        throw error("<" + name + "> has two " + aName + " attributes", aStart);
                    }
                }
                attributes.add(new Attribute(aName, decode(raw, aStart), aStart, vStart, vEnd, quote));
                i = vEnd + 1;
            }
            if (s.startsWith("/>", i)) {
                i += 2;
                return new Element(name, Collections.unmodifiableList(attributes), List.of(), List.copyOf(path),
                        start, i, i, true);
            }
            i++; // >
            int startTagEnd = i;
            List<Element> children = new ArrayList<>();
            while (true) {
                if (i >= s.length()) {
                    throw error("<" + name + "> has no end tag", start);
                }
                if (s.startsWith("</", i)) {
                    int tagStart = i;
                    i += 2;
                    String endName = name("an end tag name");
                    skipSpace();
                    if (i >= s.length() || s.charAt(i) != '>') {
                        throw error("</" + endName + " is never closed", tagStart);
                    }
                    if (!endName.equals(name)) {
                        throw error("</" + endName + "> closes <" + name + ">", tagStart);
                    }
                    i++;
                    return new Element(name, Collections.unmodifiableList(attributes), List.copyOf(children),
                            List.copyOf(path), start, startTagEnd, i, false);
                } else if (s.startsWith("<!--", i)) {
                    comment();
                } else if (s.startsWith("<![CDATA[", i)) {
                    int end = s.indexOf("]]>", i);
                    if (end < 0) {
                        throw error("a CDATA section is never closed");
                    }
                    i = end + 3;
                } else if (s.startsWith("<?", i)) {
                    pi();
                } else if (s.charAt(i) == '<') {
                    List<Integer> childPath = new ArrayList<>(path);
                    childPath.add(children.size());
                    children.add(element(childPath));
                } else {
                    i++; // text
                }
            }
        }

        private boolean skipSpace() {
            int from = i;
            while (i < s.length() && Character.isWhitespace(s.charAt(i))) {
                i++;
            }
            return i > from;
        }

        private String name(String what) throws ParseException {
            int from = i;
            while (i < s.length()) {
                char ch = s.charAt(i);
                if (Character.isLetterOrDigit(ch) || ch == '_' || ch == ':' || ch == '-' || ch == '.') {
                    i++;
                } else {
                    break;
                }
            }
            if (i == from || !(Character.isLetter(s.charAt(from)) || s.charAt(from) == '_' || s.charAt(from) == ':')) {
                throw error("expected " + what);
            }
            return s.substring(from, i);
        }

        private String decode(String raw, int at) throws ParseException {
            if (raw.indexOf('&') < 0) {
                return raw;
            }
            StringBuilder sb = new StringBuilder();
            int k = 0;
            while (k < raw.length()) {
                char ch = raw.charAt(k);
                if (ch != '&') {
                    sb.append(ch);
                    k++;
                    continue;
                }
                int semi = raw.indexOf(';', k);
                if (semi < 0) {
                    throw error("an & in a value must be written &amp;", at);
                }
                String ref = raw.substring(k + 1, semi);
                switch (ref) {
                    case "lt" -> sb.append('<');
                    case "gt" -> sb.append('>');
                    case "amp" -> sb.append('&');
                    case "quot" -> sb.append('"');
                    case "apos" -> sb.append('\'');
                    default -> {
                        try {
                            if (ref.startsWith("#x")) {
                                sb.appendCodePoint(Integer.parseInt(ref.substring(2), 16));
                            } else if (ref.startsWith("#")) {
                                sb.appendCodePoint(Integer.parseInt(ref.substring(1)));
                            } else {
                                throw error("unknown entity &" + ref + ";", at);
                            }
                        } catch (IllegalArgumentException e) {
                            throw error("bad character reference &" + ref + ";", at);
                        }
                    }
                }
                k = semi + 1;
            }
            return sb.toString();
        }

        private ParseException error(String message) {
            return error(message, i);
        }

        private ParseException error(String message, int at) {
            int line = 1;
            for (int k = 0; k < Math.min(at, s.length()); k++) {
                if (s.charAt(k) == '\n') {
                    line++;
                }
            }
            return new ParseException(message, line);
        }
    }
}
