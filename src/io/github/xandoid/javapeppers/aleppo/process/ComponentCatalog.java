package io.github.xandoid.javapeppers.aleppo.process;

import io.github.xandoid.javapeppers.aleppo.builder.RecordBuilder;
import io.github.xandoid.javapeppers.aleppo.common.Configurable;
import io.github.xandoid.javapeppers.aleppo.common.FlowEventListener;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.aleppo.filter.RecordFilter;
import io.github.xandoid.javapeppers.aleppo.monitor.MonitorProcess;
import io.github.xandoid.javapeppers.aleppo.parser.RecordParser;
import io.github.xandoid.javapeppers.aleppo.reader.SourceReader;
import io.github.xandoid.javapeppers.aleppo.source.AggregateSource;
import io.github.xandoid.javapeppers.aleppo.source.RecordSource;
import io.github.xandoid.javapeppers.aleppo.source.SourceConcentrator;
import io.github.xandoid.javapeppers.aleppo.transform.RecordTransform;
import io.github.xandoid.javapeppers.aleppo.writer.DestinationWriter;

import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

/**
 * Lists the components a dataflow config can use: for each class, the
 * elements it can be named in and the settings it takes, with their types,
 * defaults and descriptions. Config editors and documentation are built from
 * it.
 * <p>
 * From the command line:
 * <pre>
 * java -cp javapeppers.jar:... io.github.xandoid.javapeppers.aleppo.process.ComponentCatalog
 *      [--format json|markdown|xsd] [--package com.example.flows]... [--out catalog.json]
 * </pre>
 * It looks for classes in the library's packages and in any given with
 * {@code --package}, on the classpath it runs with. A component is listed if
 * ConfigurationLoader could create it: a public, concrete class of one of the
 * element kinds, with a public no-argument constructor.
 */
public final class ComponentCatalog {

    /** The package the library's components are in. */
    public static final String LIBRARY_PACKAGE = "io.github.xandoid.javapeppers";

    /**
     * The config elements that name a class, in the order they appear in a
     * config, and what kind of class each takes (as ConfigurationLoader checks).
     */
    public static final Map<String, Class<?>> ELEMENTS = elements();

    private static Map<String, Class<?>> elements() {
        Map<String, Class<?>> m = new LinkedHashMap<>();
        m.put("connector", RecordConnector.class);
        m.put("observer", FlowEventListener.class);
        m.put("aggregator", AggregateSource.class);
        m.put("concentrator", SourceConcentrator.class);
        m.put("source", RecordSource.class);
        m.put("reader", SourceReader.class);
        m.put("parser", RecordParser.class);
        m.put("filter", RecordFilter.class);
        m.put("transform", RecordTransform.class);
        m.put("monitor", MonitorProcess.class);
        m.put("action", RecordProcessor.class);
        m.put("writer", DestinationWriter.class);
        m.put("builder", RecordBuilder.class);
        return java.util.Collections.unmodifiableMap(m);
    }

    /**
     * One component.
     *
     * @param className the class to name in the config
     * @param elements  the elements it can be named in; a class that fits a
     *                  more specific element (a filter) isn't also listed under
     *                  a more general one (action)
     * @param settings  the settings it takes, or {@link Settings#UNDECLARED}
     *                  if it doesn't say (then ConfigurationLoader doesn't
     *                  check them)
     */
    public record Component(String className, List<String> elements, Settings settings) {

        /** @return the class name without its package */
        public String simpleName() {
            return className.substring(className.lastIndexOf('.') + 1);
        }
    }

    /**
     * A class that couldn't be listed, and why (it failed to load, or its
     * constructor failed).
     */
    public record Skipped(String className, String reason) {
    }

    private final List<Component> components = new ArrayList<>();
    private final List<Skipped> skipped = new ArrayList<>();

    private ComponentCatalog() {
    }

    /** The components in the library's packages. */
    public static ComponentCatalog build() {
        return build(List.of(LIBRARY_PACKAGE), ComponentCatalog.class.getClassLoader());
    }

    /**
     * The components in these packages (and their subpackages) that the
     * class loader can see.
     */
    public static ComponentCatalog build(List<String> packages, ClassLoader loader) {
        ComponentCatalog catalog = new ComponentCatalog();
        TreeSet<String> names = new TreeSet<>();
        for (String pkg : packages) {
            names.addAll(classNames(pkg, loader));
        }
        for (String name : names) {
            catalog.consider(name, loader);
        }
        return catalog;
    }

    /** @return the components, sorted by class name */
    public List<Component> components() {
        return List.copyOf(components);
    }

    /** @return the classes that looked like components but couldn't be listed */
    public List<Skipped> skipped() {
        return List.copyOf(skipped);
    }

    /** @return a catalog of just the components that pass {@code keep} */
    public ComponentCatalog only(java.util.function.Predicate<Component> keep) {
        ComponentCatalog c = new ComponentCatalog();
        components.stream().filter(keep).forEach(c.components::add);
        c.skipped.addAll(skipped);
        return c;
    }

    private void consider(String name, ClassLoader loader) {
        Class<?> c;
        try {
            // Not initialized: only the components are created, below.
            c = Class.forName(name, false, loader);
        } catch (ClassNotFoundException | LinkageError e) {
            return; // not usable here (an optional library is missing, say), so not a candidate
        }
        if (c.isInterface() || Modifier.isAbstract(c.getModifiers()) || !Modifier.isPublic(c.getModifiers())
                || c.isMemberClass() || c.isAnonymousClass() || c.isLocalClass()) {
            return;
        }
        List<String> elements = elementsFor(c);
        if (elements.isEmpty()) {
            return;
        }
        try {
            c.getConstructor();
        } catch (NoSuchMethodException | LinkageError e) {
            return; // ConfigurationLoader couldn't create it either
        }
        Settings settings = Settings.UNDECLARED;
        if (Configurable.class.isAssignableFrom(c) && ConfigurationLoader.declaresOwnSettings(c)) {
            try {
                Settings s = ((Configurable) c.getConstructor().newInstance()).settings();
                settings = s == null ? Settings.UNDECLARED : s;
            } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
                Throwable cause = e instanceof java.lang.reflect.InvocationTargetException ite ? ite.getCause() : e;
                skipped.add(new Skipped(name, "couldn't be created: " + cause));
                return;
            }
        }
        components.add(new Component(name, elements, settings));
    }

    /** The elements a class can be named in, without the more general ones it would also fit. */
    static List<String> elementsFor(Class<?> c) {
        List<String> fits = new ArrayList<>();
        for (Map.Entry<String, Class<?>> e : ELEMENTS.entrySet()) {
            if (e.getValue().isAssignableFrom(c)) {
                fits.add(e.getKey());
            }
        }
        List<String> result = new ArrayList<>();
        for (String element : fits) {
            Class<?> kind = ELEMENTS.get(element);
            boolean moreSpecific = fits.stream().map(ELEMENTS::get)
                    .anyMatch(other -> other != kind && kind.isAssignableFrom(other));
            if (!moreSpecific) {
                result.add(element);
            }
        }
        return result;
    }

    /** The names of the top-level classes in a package and its subpackages. */
    private static List<String> classNames(String pkg, ClassLoader loader) {
        String path = pkg.replace('.', '/');
        List<String> names = new ArrayList<>();
        try {
            for (URL url : java.util.Collections.list(loader.getResources(path))) {
                switch (url.getProtocol()) {
                    case "file" -> {
                        Path dir = Path.of(url.toURI());
                        try (var files = Files.walk(dir)) {
                            files.filter(f -> f.toString().endsWith(".class"))
                                    .map(f -> pkg + "." + dir.relativize(f).toString()
                                            .replace(File.separatorChar, '.').replaceAll("\\.class$", ""))
                                    .forEach(names::add);
                        }
                    }
                    case "jar" -> {
                        String spec = url.getPath(); // file:/x/y.jar!/io/github/...
                        String jarPath = spec.substring(0, spec.indexOf("!/"));
                        try (JarFile jar = new JarFile(new File(new URL(jarPath).toURI()))) {
                            for (JarEntry entry : java.util.Collections.list(jar.entries())) {
                                String n = entry.getName();
                                if (n.startsWith(path + "/") && n.endsWith(".class")) {
                                    names.add(n.substring(0, n.length() - 6).replace('/', '.'));
                                }
                            }
                        }
                    }
                    default -> {
                        // Another kind of class path entry: not searched.
                    }
                }
            }
        } catch (IOException | URISyntaxException e) {
            throw new IllegalStateException("can't list the classes in " + pkg + ": " + e, e);
        }
        return names.stream().filter(n -> !n.contains("$") && !n.endsWith("package-info") && !n.endsWith("module-info"))
                .toList();
    }

    // ----- output ----------------------------------------------------------

    /** @return the catalog as JSON */
    public String toJson() {
        StringBuilder sb = new StringBuilder();
        sb.append("{\n  \"elements\": {");
        boolean first = true;
        for (Map.Entry<String, Class<?>> e : ELEMENTS.entrySet()) {
            sb.append(first ? "\n" : ",\n").append("    ").append(json(e.getKey())).append(": ")
                    .append(json(e.getValue().getName()));
            first = false;
        }
        sb.append("\n  },\n  \"components\": [");
        first = true;
        for (Component c : components) {
            sb.append(first ? "\n" : ",\n");
            first = false;
            sb.append("    {\n      \"class\": ").append(json(c.className()))
                    .append(",\n      \"name\": ").append(json(c.simpleName()))
                    .append(",\n      \"elements\": [")
                    .append(String.join(", ", c.elements().stream().map(ComponentCatalog::json).toList()))
                    .append("],\n      \"declared\": ").append(c.settings().isDeclared());
            if (c.settings().isDeclared()) {
                sb.append(",\n      \"settings\": [");
                boolean firstSetting = true;
                for (Settings.Setting s : c.settings().list()) {
                    sb.append(firstSetting ? "\n" : ",\n");
                    firstSetting = false;
                    sb.append("        {\"name\": ").append(json(s.name()))
                            .append(", \"type\": ").append(json(s.type().word()))
                            .append(", \"required\": ").append(s.required())
                            .append(", \"prefix\": ").append(s.prefix());
                    if (s.defaultValue() != null) {
                        sb.append(", \"default\": ").append(json(s.defaultValue()));
                    }
                    if (!s.choices().isEmpty()) {
                        sb.append(", \"choices\": [")
                                .append(String.join(", ", s.choices().stream().map(ComponentCatalog::json).toList()))
                                .append("]");
                    }
                    sb.append(", \"description\": ").append(json(s.description())).append("}");
                }
                sb.append(firstSetting ? "]" : "\n      ]");
                sb.append(",\n      \"oneOf\": [")
                        .append(String.join(", ", c.settings().oneOfGroups().stream()
                                .map(g -> "[" + String.join(", ", g.stream().map(ComponentCatalog::json).toList()) + "]")
                                .toList()))
                        .append("]");
            }
            sb.append("\n    }");
        }
        sb.append(first ? "]\n}\n" : "\n  ]\n}\n");
        return sb.toString();
    }

    /** @return the catalog as a Markdown reference, one section per element */
    public String toMarkdown() {
        StringBuilder sb = new StringBuilder();
        sb.append("# Dataflow components\n\n")
                .append("Generated by `ComponentCatalog --format markdown`; don't edit it by hand. ")
                .append("Each component is named by its `class` attribute, and its other attributes ")
                .append("are the settings below.\n\n")
                .append("A config is rejected when it loads if a *flag* isn't `true` or `false`, a *count* ")
                .append("isn't a whole number (0 or more), a *number* isn't a number, or a choice isn't one ")
                .append("of its values (in any case). *file*, *folder* and *secret* settings take text; a ")
                .append("secret is best given as a `${env:...}` or `${file:...}` reference. A setting ")
                .append("ending in `*` is a family: `header.*` means any attribute starting with `header.`.\n");
        for (String element : ELEMENTS.keySet()) {
            List<Component> here = components.stream().filter(c -> c.elements().contains(element))
                    .sorted(Comparator.comparing(Component::simpleName)).toList();
            if (here.isEmpty()) {
                continue;
            }
            sb.append("\n## `<").append(element).append(">`\n");
            for (Component c : here) {
                sb.append("\n### ").append(c.simpleName()).append("\n\n`").append(c.className()).append("`\n\n");
                Settings s = c.settings();
                if (!s.isDeclared()) {
                    sb.append("Doesn't declare its settings, so they aren't checked.\n");
                    continue;
                }
                if (s.list().isEmpty()) {
                    sb.append("Takes no settings.\n");
                    continue;
                }
                sb.append("| Setting | Type | Required | Default | Description |\n")
                        .append("|---|---|---|---|---|\n");
                for (Settings.Setting setting : s.list()) {
                    String type = setting.type() == Settings.Type.CHOICE
                            ? String.join(" \\| ", setting.choices().stream().map(v -> "`" + v + "`").toList())
                            : setting.type().word();
                    sb.append("| `").append(setting.name()).append(setting.prefix() ? "*" : "").append("` | ")
                            .append(type).append(" | ").append(setting.required() ? "yes" : "")
                            .append(" | ").append(setting.defaultValue() == null ? "" : "`" + md(setting.defaultValue()) + "`")
                            .append(" | ").append(md(setting.description())).append(" |\n");
                }
                for (List<String> group : s.oneOfGroups()) {
                    sb.append("\nNeeds at least one of ")
                            .append(String.join(", ", group.stream().map(g -> "`" + g + "`").toList())).append(".\n");
                }
            }
        }
        return sb.toString();
    }

    /**
     * Settings that dataflow.xsd declares by hand, with stricter types the
     * framework itself relies on, so the generated schema leaves them out.
     */
    private static final Map<String, List<String>> DECLARED_IN_DATAFLOW_XSD =
            Map.of("connector", List.of("file", "doheader", "minrows", "maxrows", "instances"));

    /**
     * The catalog as dataflow-components.xsd, which dataflow.xsd includes.
     * For each element it gives a {@code <element>Class} type, which suggests
     * the known classes but accepts any, and a {@code <element>Settings}
     * attribute group declaring every setting any of those classes takes,
     * documented with which class takes it.
     * <p>
     * XSD can't make an element's attributes depend on its class, so the
     * declarations only suggest and document: every value is accepted (flags
     * and choices suggest their values). ConfigurationLoader checks each
     * component's settings against its own class.
     */
    public String toXsd() {
        StringBuilder sb = new StringBuilder();
        sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
                .append("<xs:schema xmlns:xs=\"http://www.w3.org/2001/XMLSchema\" elementFormDefault=\"unqualified\">\n\n")
                .append("    <xs:annotation><xs:documentation>\n")
                .append("  Generated by ComponentCatalog; don't edit it by hand. To regenerate it\n")
                .append("  after changing a component's settings:\n\n")
                .append("    java -cp CLASSPATH io.github.xandoid.javapeppers.aleppo.process.ComponentCatalog \\\n")
                .append("         --format xsd --out src/io/github/xandoid/javapeppers/aleppo/process/dataflow-components.xsd\n\n")
                .append("  dataflow.xsd includes it, so editors suggest each element's classes and\n")
                .append("  settings. It accepts any class and any value: an XSD can't tie an\n")
                .append("  element's settings to its class, so ConfigurationLoader checks those.\n")
                .append("    </xs:documentation></xs:annotation>\n\n")
                .append("    <!-- true or false suggested; anything accepted (see above). -->\n")
                .append("    <xs:simpleType name=\"suggestFlag\">\n")
                .append("        <xs:union memberTypes=\"xs:string\">\n")
                .append(enumeration(List.of("true", "false"), "            "))
                .append("        </xs:union>\n")
                .append("    </xs:simpleType>\n");
        for (String element : ELEMENTS.keySet()) {
            List<Component> here = components.stream().filter(c -> c.elements().contains(element))
                    .sorted(Comparator.comparing(Component::className)).toList();
            sb.append("\n    <!-- ===== <").append(element).append("> ")
                    .append("=".repeat(Math.max(3, 66 - element.length()))).append(" -->\n\n");

            // The class attribute: the known classes suggested, any class name accepted.
            sb.append("    <xs:simpleType name=\"").append(element).append("Class\">\n")
                    .append("        <xs:union memberTypes=\"className\">\n")
                    .append("            <xs:simpleType>\n")
                    .append("                <xs:restriction base=\"xs:string\">\n");
            for (Component c : here) {
                sb.append("                    <xs:enumeration value=\"").append(xml(c.className())).append("\">\n")
                        .append("                        <xs:annotation><xs:documentation>")
                        .append(xml(classDoc(c))).append("</xs:documentation></xs:annotation>\n")
                        .append("                    </xs:enumeration>\n");
            }
            if (here.isEmpty()) {
                sb.append("                    <xs:pattern value=\".*\"/>\n");
            }
            sb.append("                </xs:restriction>\n")
                    .append("            </xs:simpleType>\n")
                    .append("        </xs:union>\n")
                    .append("    </xs:simpleType>\n\n");

            // Every setting any of them takes, by name.
            Map<String, List<Map.Entry<Component, Settings.Setting>>> byName = new java.util.TreeMap<>();
            List<String> skip = DECLARED_IN_DATAFLOW_XSD.getOrDefault(element, List.of());
            for (Component c : here) {
                for (Settings.Setting s : c.settings().list()) {
                    if (!s.prefix() && !skip.contains(s.name()) && !s.name().equals("class")) {
                        byName.computeIfAbsent(s.name(), k -> new ArrayList<>()).add(Map.entry(c, s));
                    }
                }
            }
            sb.append("    <xs:attributeGroup name=\"").append(element).append("Settings\">\n");
            for (Map.Entry<String, List<Map.Entry<Component, Settings.Setting>>> e : byName.entrySet()) {
                List<Settings.Setting> all = e.getValue().stream().map(Map.Entry::getValue).toList();
                List<String> choices = all.stream().flatMap(s -> s.choices().stream()).distinct().toList();
                boolean flag = all.stream().anyMatch(s -> s.type() == Settings.Type.FLAG);
                String doc = String.join("\n", e.getValue().stream()
                        .map(cs -> cs.getKey().simpleName() + ": " + settingDoc(cs.getValue())).toList());
                sb.append("        <xs:attribute name=\"").append(xml(e.getKey())).append("\"");
                if (choices.isEmpty()) {
                    sb.append(" type=\"").append(flag ? "suggestFlag" : "xs:string").append("\">\n")
                            .append("            <xs:annotation><xs:documentation>").append(xml(doc))
                            .append("</xs:documentation></xs:annotation>\n");
                } else {
                    sb.append(">\n")
                            .append("            <xs:annotation><xs:documentation>").append(xml(doc))
                            .append("</xs:documentation></xs:annotation>\n")
                            .append("            <xs:simpleType>\n")
                            .append("                <xs:union memberTypes=\"xs:string\">\n")
                            .append(enumeration(choices, "                    "))
                            .append("                </xs:union>\n")
                            .append("            </xs:simpleType>\n");
                }
                sb.append("        </xs:attribute>\n");
            }
            sb.append("    </xs:attributeGroup>\n");
        }
        return sb.append("\n</xs:schema>\n").toString();
    }

    private static String enumeration(List<String> values, String indent) {
        StringBuilder sb = new StringBuilder();
        sb.append(indent).append("<xs:simpleType>\n")
                .append(indent).append("    <xs:restriction base=\"xs:string\">\n");
        for (String v : values) {
            sb.append(indent).append("        <xs:enumeration value=\"").append(xml(v)).append("\"/>\n");
        }
        return sb.append(indent).append("    </xs:restriction>\n")
                .append(indent).append("</xs:simpleType>\n").toString();
    }

    private static String classDoc(Component c) {
        Settings s = c.settings();
        if (!s.isDeclared()) {
            return c.simpleName() + ". Its settings aren't declared.";
        }
        if (s.list().isEmpty()) {
            return c.simpleName() + ". Takes no settings.";
        }
        return c.simpleName() + ". Settings: " + String.join(", ", s.list().stream()
                .map(x -> x.prefix() ? x.name() + "*" : x.required() ? x.name() + " (required)" : x.name()).toList()) + ".";
    }

    private static String settingDoc(Settings.Setting s) {
        String kind = switch (s.type()) {
            case FLAG -> "true or false";
            case COUNT -> "a whole number";
            case NUMBER -> "a number";
            case CHOICE -> String.join(", ", s.choices());
            case FILE -> "a file";
            case FOLDER -> "a folder";
            case SECRET -> "a secret, best given as ${env:...} or ${file:...}";
            case TEXT -> null;
        };
        List<String> notes = new ArrayList<>();
        if (s.required()) {
            notes.add("required");
        }
        if (kind != null) {
            notes.add(kind);
        }
        if (s.defaultValue() != null) {
            notes.add("default " + s.defaultValue());
        }
        return s.description() + (notes.isEmpty() ? "" : " (" + String.join("; ", notes) + ")");
    }

    private static String xml(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }

    private static String md(String s) {
        return s.replace("|", "\\|").replace("\n", " ");
    }

    static String json(String s) {
        StringBuilder sb = new StringBuilder("\"");
        for (char ch : s.toCharArray()) {
            switch (ch) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        sb.append(String.format("\\u%04x", (int) ch));
                    } else {
                        sb.append(ch);
                    }
                }
            }
        }
        return sb.append('"').toString();
    }

    // ----- command line ----------------------------------------------------

    public static void main(String[] args) {
        System.exit(run(args, System.out, System.err));
    }

    /** The command, with its output streams; returns the exit status. */
    static int run(String[] args, PrintStream out, PrintStream err) {
        String format = "json";
        String file = null;
        List<String> packages = new ArrayList<>(List.of(LIBRARY_PACKAGE));
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            boolean hasValue = i + 1 < args.length;
            switch (a) {
                case "--format" -> {
                    if (!hasValue) {
                        return usage(err, "--format needs json, markdown or xsd");
                    }
                    format = args[++i];
                }
                case "--package" -> {
                    if (!hasValue) {
                        return usage(err, "--package needs a package name");
                    }
                    packages.add(args[++i]);
                }
                case "--out" -> {
                    if (!hasValue) {
                        return usage(err, "--out needs a file name");
                    }
                    file = args[++i];
                }
                case "--help", "-h" -> {
                    usage(out, null);
                    return 0;
                }
                default -> {
                    return usage(err, "unknown option " + a);
                }
            }
        }
        if (!List.of("json", "markdown", "xsd").contains(format)) {
            return usage(err, "--format must be json, markdown or xsd, not " + format);
        }
        ComponentCatalog catalog = build(packages, ComponentCatalog.class.getClassLoader());
        for (Skipped s : catalog.skipped()) {
            err.println("Skipped " + s.className() + ": " + s.reason());
        }
        String text = switch (format) {
            case "markdown" -> catalog.toMarkdown();
            case "xsd" -> catalog.toXsd();
            default -> catalog.toJson();
        };
        if (file == null) {
            out.print(text);
        } else {
            try {
                Files.writeString(Path.of(file), text, StandardCharsets.UTF_8);
            } catch (IOException e) {
                err.println("Can't write " + file + ": " + e.getMessage());
                return 1;
            }
            err.println("Wrote " + catalog.components().size() + " components to " + file);
        }
        return 0;
    }

    private static int usage(PrintStream to, String problem) {
        if (problem != null) {
            to.println(problem);
        }
        to.println("Usage: ComponentCatalog [--format json|markdown|xsd] [--package NAME]... [--out FILE]");
        to.println("Lists the dataflow components on the classpath and the settings each one takes.");
        return problem == null ? 0 : 2;
    }
}
