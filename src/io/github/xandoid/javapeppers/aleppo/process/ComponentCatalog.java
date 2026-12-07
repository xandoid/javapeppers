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
 *      [--format json|markdown] [--package com.example.flows]... [--out catalog.json]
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
                        return usage(err, "--format needs json or markdown");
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
        if (!format.equals("json") && !format.equals("markdown")) {
            return usage(err, "--format must be json or markdown, not " + format);
        }
        ComponentCatalog catalog = build(packages, ComponentCatalog.class.getClassLoader());
        for (Skipped s : catalog.skipped()) {
            err.println("Skipped " + s.className() + ": " + s.reason());
        }
        String text = format.equals("json") ? catalog.toJson() : catalog.toMarkdown();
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
        to.println("Usage: ComponentCatalog [--format json|markdown] [--package NAME]... [--out FILE]");
        to.println("Lists the dataflow components on the classpath and the settings each one takes.");
        return problem == null ? 0 : 2;
    }
}
