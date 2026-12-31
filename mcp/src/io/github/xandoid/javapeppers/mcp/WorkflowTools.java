package io.github.xandoid.javapeppers.mcp;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.process.ComponentCatalog;
import io.github.xandoid.javapeppers.aleppo.process.ConfigurationLoader;
import io.github.xandoid.javapeppers.habanero.util.misc.LegacyNames;
import io.github.xandoid.javapeppers.habanero.util.xml.SafeXmlParsers;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;

import javax.xml.parsers.ParserConfigurationException;
import javax.xml.transform.TransformerException;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * What the server's tools do, without the MCP parts: list the components,
 * describe one, and check a workflow. Nothing here runs a workflow.
 */
public class WorkflowTools {

    /**
     * A tool's answer.
     *
     * @param text  the answer, or what was wrong with the question
     * @param error true if the tool couldn't do what it was asked. A workflow
     *              with problems isn't an error: finding them is the tool's job
     */
    public record Answer(String text, boolean error) {
    }

    /** The example workflow shown with the component list. */
    static final String EXAMPLE = "csv-to-json-lines.xml";

    /** A ${provider:...} reference, as SecretResolver reads them ($${ is a literal). */
    private static final Pattern REFERENCE = Pattern.compile("(?<!\\$)\\$\\{[A-Za-z][A-Za-z0-9_.\\-]*:[^}]*}");

    private static final String ALEPPO_PROCESS = ComponentCatalog.LIBRARY_PACKAGE + ".aleppo.action.AleppoProcess";

    private final ComponentCatalog catalog;

    /** @param extraPackages packages of your own components, to offer as well as the library's */
    public WorkflowTools(List<String> extraPackages) {
        List<String> packages = new ArrayList<>();
        packages.add(ComponentCatalog.LIBRARY_PACKAGE);
        packages.addAll(extraPackages);
        catalog = ComponentCatalog.build(packages, WorkflowTools.class.getClassLoader());
    }

    /**
     * The components, grouped by the element each goes in.
     *
     * @param element list only this element's components, or null for all of
     *                them, after a guide to the format and an example
     */
    public Answer listComponents(String element) {
        boolean all = element == null || element.isBlank();
        if (!all && !ComponentCatalog.ELEMENTS.containsKey(element.trim())) {
            return new Answer("No component goes in <" + element.trim() + ">. The elements that take one are: "
                    + String.join(", ", ComponentCatalog.ELEMENTS.keySet()) + ".", true);
        }
        StringBuilder sb = new StringBuilder();
        if (all) {
            sb.append(guide()).append("\nAn example:\n\n```xml\n").append(resource("/examples/" + EXAMPLE).strip())
                    .append("\n```\n\n");
        }
        sb.append("Required settings are marked *. Use describe_component for what each setting does.\n");
        for (String e : all ? ComponentCatalog.ELEMENTS.keySet() : List.of(element.trim())) {
            sb.append("\n## ").append(e).append("\n\n");
            for (ComponentCatalog.Component c : catalog.components()) {
                if (c.elements().contains(e)) {
                    sb.append("- `").append(c.className()).append("`: ").append(summary(c.settings())).append('\n');
                }
            }
        }
        return new Answer(sb.toString(), false);
    }

    private static String summary(Settings settings) {
        if (!settings.isDeclared()) {
            return "doesn't declare its settings, so they aren't checked";
        }
        if (settings.list().isEmpty()) {
            return "no settings";
        }
        return settings.list().stream()
                .map(s -> s.name() + (s.prefix() ? "…" : "") + (s.required() ? "*" : ""))
                .collect(Collectors.joining(", "));
    }

    /**
     * One component's settings, as the catalog's JSON.
     *
     * @param name its class name, with or without the package
     */
    public Answer describeComponent(String name) {
        if (name == null || name.isBlank()) {
            return new Answer("Give the component's class name.", true);
        }
        String wanted = LegacyNames.current(name.trim());
        ComponentCatalog found = catalog.only(c -> c.className().equals(wanted) || c.simpleName().equalsIgnoreCase(wanted));
        if (found.components().isEmpty()) {
            return new Answer("There is no component called " + wanted + ". list_components lists them.", true);
        }
        return new Answer(found.toJson(), false);
    }

    /**
     * Checks a workflow with {@link ConfigurationLoader#check(String)}, which
     * opens nothing and connects to nothing.
     * <p>
     * The workflow comes from an AI assistant and the answer goes back to it,
     * so two things are done first. Only classes in the catalog are accepted,
     * as checking a class creates it. And no ${...} reference is looked up:
     * an environment variable or file must not be readable through a message
     * that quotes its value, such as "class ... was not found".
     */
    public Answer checkWorkflow(String xml) {
        if (xml == null || xml.isBlank()) {
            return new Answer("Give the workflow's XML.", true);
        }
        Document doc;
        try {
            doc = SafeXmlParsers.newDocumentBuilder().parse(new InputSource(new StringReader(xml)));
        } catch (SAXException | IOException e) {
            return problems(List.of("The XML can't be read: " + e.getMessage()), "");
        } catch (ParserConfigurationException e) {
            throw new IllegalStateException(e);
        }

        List<String> classProblems = new ArrayList<>();
        TreeSet<String> references = new TreeSet<>();
        boolean[] runnable = {false};
        prepare(doc.getDocumentElement(), classProblems, references, runnable);
        if (!classProblems.isEmpty()) {
            return problems(classProblems, "\nThe rest of the workflow is checked once these are fixed.\n");
        }

        // As written unless it could hold a reference (which an entity can spell without a "$").
        List<String> found = ConfigurationLoader.check(xml.contains("$") || xml.contains("&") ? write(doc) : xml).stream()
                .map(ConfigurationLoader.Problem::message).toList();
        StringBuilder notes = new StringBuilder();
        if (!references.isEmpty()) {
            notes.append("\nThese references weren't looked up; each must have a value where the workflow runs:\n");
            references.forEach(r -> notes.append("- ").append(r).append('\n'));
        }
        if (runnable[0]) {
            notes.append("\nAleppoProcess passes its settings to the class in its runnable setting, so neither was checked.\n");
        }
        if (!found.isEmpty()) {
            return problems(found, notes.toString());
        }
        return new Answer("No problems found. Files, databases and brokers weren't tried, so loading can still fail on those.\n"
                + notes, false);
    }

    private static Answer problems(List<String> problems, String notes) {
        return new Answer(problems.size() + (problems.size() == 1 ? " problem" : " problems") + ":\n"
                + problems.stream().map(p -> "- " + p + "\n").collect(Collectors.joining()) + notes, false);
    }

    /** Checks the class each element names, and puts stand-ins for its references. */
    private void prepare(Element e, List<String> problems, TreeSet<String> references, boolean[] runnable) {
        if (ComponentCatalog.ELEMENTS.containsKey(e.getNodeName()) && !e.getAttribute("class").isBlank()) {
            String written = e.getAttribute("class").trim();
            String name = LegacyNames.current(written);
            Optional<ComponentCatalog.Component> component = catalog.components().stream()
                    .filter(c -> c.className().equals(name)).findFirst();
            if (written.contains("${")) {
                problems.add("<" + e.getNodeName() + ">: class must be a class name, not a reference (" + written + ")");
            } else if (component.isEmpty()) {
                problems.add("<" + e.getNodeName() + ">: " + written + " isn't a known component" + suggestion(name));
            } else {
                runnable[0] |= name.equals(ALEPPO_PROCESS);
                standIns(e, component.get().settings(), references);
            }
        } else {
            standIns(e, Settings.UNDECLARED, references);
        }
        NodeList children = e.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            if (children.item(i) instanceof Element child) {
                prepare(child, problems, references, runnable);
            }
        }
    }

    private String suggestion(String name) {
        String simple = name.substring(name.lastIndexOf('.') + 1);
        List<String> same = catalog.components().stream().filter(c -> c.simpleName().equalsIgnoreCase(simple))
                .map(ComponentCatalog.Component::className).toList();
        return same.isEmpty() ? " (list_components lists them)" : " (did you mean " + String.join(" or ", same) + "?)";
    }

    /** Replaces each value that has a reference with one its setting accepts. */
    private static void standIns(Element e, Settings settings, TreeSet<String> references) {
        NamedNodeMap attributes = e.getAttributes();
        for (int i = 0; i < attributes.getLength(); i++) {
            Node a = attributes.item(i);
            Matcher m = REFERENCE.matcher(a.getNodeValue());
            boolean any = false;
            while (m.find()) {
                references.add(m.group());
                any = true;
            }
            // Anything with "${" is replaced, so that none can reach the resolver,
            // even one that REFERENCE doesn't recognise.
            if (any || a.getNodeValue().contains("${")) {
                Settings.Setting setting = settings.isDeclared() ? settings.find(a.getNodeName()).orElse(null) : null;
                a.setNodeValue(standIn(a.getNodeName(), setting));
            }
        }
    }

    private static String standIn(String attribute, Settings.Setting setting) {
        // The framework's own settings, which dataflow.xsd checks.
        switch (attribute) {
            case "minrows", "maxrows", "instances" -> {
                return "1";
            }
            case "doheader", "iskey" -> {
                return "true";
            }
            default -> {
            }
        }
        if (setting == null) {
            return "x";
        }
        return switch (setting.type()) {
            case FLAG -> "true";
            case COUNT, NUMBER -> "1";
            case CHOICE -> setting.choices().get(0);
            default -> "x";
        };
    }

    private static String write(Document doc) {
        try {
            StringWriter out = new StringWriter();
            // The JDK's own: Saxon, on the class path for XSLT, may be the default.
            TransformerFactory.newDefaultInstance().newTransformer().transform(new DOMSource(doc), new StreamResult(out));
            return out.toString();
        } catch (TransformerException e) {
            throw new IllegalStateException(e);
        }
    }

    static String guide() {
        return resource("/workflow-guide.md");
    }

    /** A text file from the class path. */
    static String resource(String path) {
        try (InputStream in = WorkflowTools.class.getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException(path + " is missing from the class path");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
