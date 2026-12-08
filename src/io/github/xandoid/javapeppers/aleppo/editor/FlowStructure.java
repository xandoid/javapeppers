package io.github.xandoid.javapeppers.aleppo.editor;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.process.ComponentCatalog;

import java.util.List;
import java.util.Map;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.optional;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.required;

/**
 * What a dataflow config's elements may contain, in the editor's terms: which
 * children each element can have, how many, in what order, and what a new
 * one looks like. It follows dataflow.xsd and ConfigurationLoader.
 */
public final class FlowStructure {

    private FlowStructure() {
    }

    /** The schema location a new config names, so editors can check and complete it. */
    public static final String SCHEMA_URL = "https://raw.githubusercontent.com/xandoid/javapeppers/master/"
            + "src/io/github/xandoid/javapeppers/aleppo/process/dataflow.xsd";

    private static final String PKG = "io.github.xandoid.javapeppers.aleppo.";

    /** A new config: one connector with an empty source and destination. */
    public static final String NEW_CONFIG = """
            <?xml version="1.0" encoding="UTF-8"?>
            <dataflow xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                      xsi:noNamespaceSchemaLocation="%s">
                <connector class="%sconnector.RecordConnector">
                    <source class="%ssource.RecordSource"/>
                    <destination/>
                </connector>
            </dataflow>
            """.formatted(SCHEMA_URL, PKG, PKG);

    /** A child an element may have: at most {@code max} of them. */
    public record Child(String element, int max) {
    }

    private static final int MANY = Integer.MAX_VALUE;

    /** For each element, the children it may have, in the order they are best written. */
    private static final Map<String, List<Child>> CHILDREN = Map.ofEntries(
            Map.entry("dataflow", List.of(new Child("connector", MANY))),
            Map.entry("connector", List.of(new Child("source", 1), new Child("aggregator", 1),
                    new Child("concentrator", 1), new Child("observers", 1), new Child("process", 1),
                    new Child("destination", MANY))),
            Map.entry("source", List.of(new Child("reader", 1), new Child("parser", 1))),
            Map.entry("aggregator", List.of(new Child("source", MANY))),
            Map.entry("concentrator", List.of(new Child("source", 1))),
            Map.entry("observers", List.of(new Child("observer", MANY))),
            Map.entry("process", List.of(new Child("filter", MANY), new Child("transform", MANY),
                    new Child("monitor", MANY), new Child("action", MANY))),
            Map.entry("destination", List.of(new Child("builder", 1), new Child("writer", 1))),
            Map.entry("reader", List.of(new Child("record", 1))),
            Map.entry("filter", List.of(new Child("record", 1))),
            Map.entry("transform", List.of(new Child("record", 1))),
            Map.entry("monitor", List.of(new Child("record", 1))),
            Map.entry("action", List.of(new Child("record", 1))),
            Map.entry("writer", List.of(new Child("record", 1))),
            Map.entry("record", List.of(new Child("field", MANY))));

    /** Children of which a connector may have only one between them: where its records come from. */
    private static final List<String> SOURCES = List.of("source", "aggregator", "concentrator");

    /** Process steps keep their order (it is the order records pass through them). */
    private static final List<String> STEPS = List.of("filter", "transform", "monitor", "action");

    private static final Map<String, String> DESCRIPTIONS = Map.ofEntries(
            Map.entry("dataflow", "A dataflow: one or more connectors, each moving records from a source to destinations."),
            Map.entry("connector", "Moves records from its source through its process steps to its destinations."),
            Map.entry("source", "Where records come from: a reader, and a parser that turns what it reads into records."),
            Map.entry("aggregator", "Combines records from several sources."),
            Map.entry("concentrator", "Collects a source's records with the same key into one."),
            Map.entry("observers", "Components told about the flow's events (start, end, failure)."),
            Map.entry("observer", "Told about the flow's events: writes them to a file, publishes them, and so on."),
            Map.entry("process", "The steps each record passes through, in order."),
            Map.entry("filter", "Lets some records through and drops the rest."),
            Map.entry("transform", "Changes each record."),
            Map.entry("monitor", "Watches the records go by: counts, statistics, frequencies."),
            Map.entry("action", "Does something for each record: runs a command, calls a service, sends mail."),
            Map.entry("destination", "Where records go: a builder that formats each record, and a writer that sends it."),
            Map.entry("reader", "Reads the raw input: lines of a file, rows of a query, messages."),
            Map.entry("parser", "Turns what the reader read into a record of fields."),
            Map.entry("builder", "Formats each record for the writer: CSV, JSON, fixed width, and so on."),
            Map.entry("writer", "Sends each formatted record somewhere: a file, a database, a service."),
            Map.entry("record", "A record layout, for components that need one."),
            Map.entry("field", "One field of the record layout."));

    /** The settings of elements that don't name a class (from dataflow.xsd). */
    private static final Map<String, Settings> OWN_SETTINGS = Map.of(
            "dataflow", Settings.NONE,
            "observers", Settings.NONE,
            "process", Settings.NONE,
            "destination", Settings.of(optional("maxrows", "stop after this many records").count()),
            "record", Settings.of(required("name", "the record's name")),
            "field", Settings.of(required("name", "the field's name"),
                    optional("iskey", "true if the field is part of the record's key", "false").flag()));

    /** @return the children {@code parent} may have, in the order they are best written */
    public static List<Child> children(String parent) {
        return CHILDREN.getOrDefault(parent, List.of());
    }

    /** @return true if {@code element} names a component class */
    public static boolean isComponent(String element) {
        return ComponentCatalog.ELEMENTS.containsKey(element);
    }

    /** @return what the element is for, in a sentence */
    public static String description(String element) {
        return DESCRIPTIONS.getOrDefault(element, "");
    }

    /** @return the settings of an element that doesn't name a class, or UNDECLARED if it isn't one */
    public static Settings ownSettings(String element) {
        return OWN_SETTINGS.getOrDefault(element, Settings.UNDECLARED);
    }

    /**
     * Whether another {@code child} can be added to {@code parent}, as it now
     * stands: it may have that child, and doesn't have as many as it may.
     */
    public static boolean canAdd(ConfigDocument.Element parent, String child) {
        for (Child c : children(parent.name())) {
            if (c.element().equals(child)) {
                if (parent.name().equals("connector") && SOURCES.contains(child)) {
                    return parent.children().stream().noneMatch(e -> SOURCES.contains(e.name()));
                }
                return parent.children(child).size() < c.max();
            }
        }
        return false;
    }

    /**
     * Where a new {@code child} goes among {@code parent}'s children: after
     * those that are best written before it, and after any of its own kind.
     * Process steps go last, as their order is the order records pass them.
     */
    public static int insertIndex(ConfigDocument.Element parent, String child) {
        if (STEPS.contains(child)) {
            return parent.children().size();
        }
        List<Child> order = children(parent.name());
        int rank = rank(order, child);
        int index = 0;
        for (int i = 0; i < parent.children().size(); i++) {
            if (rank(order, parent.children().get(i).name()) <= rank) {
                index = i + 1;
            }
        }
        return index;
    }

    private static int rank(List<Child> order, String element) {
        for (int i = 0; i < order.size(); i++) {
            if (order.get(i).element().equals(element)) {
                return i;
            }
        }
        return order.size();
    }

    /**
     * The text of a new element: a component with its class (which may be
     * empty, to be chosen), a connector with an empty source and destination,
     * and so on. Tabs mark nesting (see {@link ConfigDocument#addChild}).
     */
    public static String template(String element, String className) {
        String cls = className == null ? "" : ConfigDocument.escape(className, '"');
        return switch (element) {
            case "connector" -> "<connector class=\"" + PKG + "connector.RecordConnector\">\n"
                    + "\t<source class=\"" + PKG + "source.RecordSource\"/>\n"
                    + "\t<destination/>\n"
                    + "</connector>";
            case "source" -> "<source class=\"" + (className == null ? PKG + "source.RecordSource" : cls) + "\"/>";
            case "record" -> "<record name=\"record\"/>";
            case "field" -> "<field name=\"\"/>";
            default -> isComponent(element) ? "<" + element + " class=\"" + cls + "\"/>" : "<" + element + "/>";
        };
    }

    /** A short label for an element in the editor's tree: "writer: HttpWriter". */
    public static String label(ConfigDocument.Element e) {
        String cls = e.get("class");
        if (cls != null) {
            String simple = cls.trim().substring(cls.trim().lastIndexOf('.') + 1);
            return e.name() + ": " + (simple.isEmpty() ? "(choose a class)" : simple);
        }
        String name = e.get("name");
        return name == null ? e.name() : e.name() + ": " + (name.isEmpty() ? "(no name)" : name);
    }
}
