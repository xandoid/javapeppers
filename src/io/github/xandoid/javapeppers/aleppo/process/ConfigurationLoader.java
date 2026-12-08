/* 
 */
package io.github.xandoid.javapeppers.aleppo.process;

import io.github.xandoid.javapeppers.habanero.util.misc.LegacyNames;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretException;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.builder.*;
import io.github.xandoid.javapeppers.aleppo.common.*;
import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.aleppo.destination.RecordDestination;
import io.github.xandoid.javapeppers.aleppo.filter.RecordFilter;
import io.github.xandoid.javapeppers.aleppo.monitor.MonitorProcess;
import io.github.xandoid.javapeppers.aleppo.common.Configurable;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.parser.JSONParser;
import io.github.xandoid.javapeppers.aleppo.parser.NullRecordParser;
import io.github.xandoid.javapeppers.aleppo.parser.ParserFactory;
import io.github.xandoid.javapeppers.aleppo.parser.RecordParser;
import io.github.xandoid.javapeppers.aleppo.reader.SourceReader;
import io.github.xandoid.javapeppers.aleppo.reader.UISourceReader;
import io.github.xandoid.javapeppers.aleppo.source.AggregateSource;
import io.github.xandoid.javapeppers.aleppo.source.RecordSource;
import io.github.xandoid.javapeppers.aleppo.source.SourceConcentrator;
import io.github.xandoid.javapeppers.aleppo.transform.RecordTransform;
import io.github.xandoid.javapeppers.aleppo.writer.*;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;
import org.w3c.dom.*;
import org.xml.sax.SAXException;

import javax.xml.parsers.DocumentBuilder;
import io.github.xandoid.javapeppers.habanero.util.xml.SafeXmlParsers;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.XMLConstants;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamSource;
import javax.xml.validation.Schema;
import javax.xml.validation.SchemaFactory;
import javax.xml.validation.Validator;
import org.xml.sax.ErrorHandler;
import org.xml.sax.SAXParseException;
import java.io.InputStream;
import java.net.URL;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.*;

public class ConfigurationLoader {

    public ArrayList<RecordConnector> initializeWithString(String configString) {
        ArrayList<RecordConnector> retval = new ArrayList<>();
        if (configString == null || configString.trim().length() == 0) {
            retval = null;
            logger.error(AleppoMessages.getString(AleppoMessages.getString("ConfigurationLoader.11"))); //$NON-NLS-1$
        } else {
            try {
                DocumentBuilder dbldr = SafeXmlParsers.newDocumentBuilder();
                Document doc = dbldr.parse(new ByteArrayInputStream(configString.getBytes()));
                NodeList flowlist = doc.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_DATAFLOW_TAG);

                if (flowlist.getLength() != 1) {
                    logger.error(AleppoMessages.getString("ConfigurationLoader.1")); //$NON-NLS-1$
                    retval = null;
                } else {

                    // Every element must be one the loader knows; anything else is a
                    // mistake that would otherwise be silently ignored.
                    checkElements((Element) flowlist.item(0));
                    // Then the structure and the framework's own attributes, against
                    // dataflow.xsd: what goes inside what, required classes, values.
                    checkAgainstSchema((Element) flowlist.item(0));

                    NodeList connlist = doc.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_CONNECTOR_TAG);
                    for (int i = 0; i < connlist.getLength(); i++) {
                        Element c = (Element) connlist.item(i);
                        Attr a = c.getAttributeNode("instances");
                        if (a != null) {
                            // Through getAttributeFromNode, so ${...} references work here too.
                            int instances = Integer.parseInt(getAttributeFromNode(c, "instances").trim());
                            for (int j = 0; j < instances; j++) {
                                instance_num = j;
                                retval.add(createConnector(c));
                            }
                        } else {
                            retval.add(createConnector(c));
                        }
                    }
                }
            } catch (SAXException | ParserConfigurationException | IOException e) {
                retval = null;
                logger.error(e.toString());
            } catch (SecretException | ConfigException e) {
                retval = null;
                logger.error("Dataflow config: " + e.getMessage());
            }
        }
        return retval;
    }

    /**
     * A problem {@link #check(String)} found.
     *
     * @param path    the element it is in, as the index of each element on the
     *                way down from the dataflow element (empty for the dataflow
     *                element itself), or null if it isn't in one (the text
     *                isn't XML, say)
     * @param message what is wrong
     */
    public record Problem(List<Integer> path, String message) {
    }

    /**
     * Checks a config without setting anything up, and reports every problem
     * found rather than stopping at the first: XML that can't be read,
     * unknown elements, what dataflow.xsd finds, and for each component its
     * class (that it exists, can be created and is the right kind) and its
     * settings. Components are created to ask for their settings, but never
     * initialized: no file is opened and nothing is connected to.
     * <p>
     * A config with no problems should load, but loading can still fail on
     * what only setting up finds (a missing input file, an unreachable broker).
     *
     * @return the problems, in document order; empty if there are none
     */
    public static List<Problem> check(String config) {
        List<Problem> problems = new ArrayList<>();
        Document doc;
        try {
            doc = SafeXmlParsers.newDocumentBuilder().parse(new ByteArrayInputStream(config.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        } catch (SAXParseException e) {
            problems.add(new Problem(null, "line " + e.getLineNumber() + ": " + e.getMessage()));
            return problems;
        } catch (SAXException | IOException | ParserConfigurationException e) {
            problems.add(new Problem(null, String.valueOf(e.getMessage())));
            return problems;
        }
        Element root = doc.getDocumentElement();
        if (!root.getNodeName().equals(AleppoConstants.ALEPPO_CONFIG_DATAFLOW_TAG)) {
            problems.add(new Problem(List.of(), "the root element must be <dataflow>, not <" + root.getNodeName() + ">"));
            return problems;
        }
        for (Map.Entry<Element, String> p : schemaProblems(root)) {
            problems.add(new Problem(p.getKey() == null ? null : elementPath(p.getKey()), p.getValue()));
        }
        checkTree(root, problems);
        // Document order: by path, problems outside any element first.
        problems.sort(Comparator.comparing(Problem::path, Comparator.nullsFirst((a, b) -> {
            for (int i = 0; i < Math.min(a.size(), b.size()); i++) {
                if (!a.get(i).equals(b.get(i))) {
                    return Integer.compare(a.get(i), b.get(i));
                }
            }
            return Integer.compare(a.size(), b.size());
        })));
        return problems;
    }

    /** The checks of {@link #check(String)} for one element and those inside it. */
    private static void checkTree(Element e, List<Problem> problems) {
        String name = e.getNodeName();
        List<Integer> path = elementPath(e);
        if (!KNOWN_ELEMENTS.contains(name)) {
            String hint = closest(name);
            problems.add(new Problem(path, "<" + name + "> at " + path(e.getParentNode())
                    + " isn't a known element" + (hint == null ? "" : " (did you mean <" + hint + ">?)")));
            return; // what is inside it isn't read
        }
        Class<?> kind = ComponentCatalog.ELEMENTS.get(name);
        if (kind != null && e.hasAttribute(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_CLASS)) {
            // (A missing class attribute is reported by the schema.)
            try {
                instantiate(e, kind); // created and its settings checked, never initialized
            } catch (ConfigException | SecretException ex) {
                problems.add(new Problem(path, ex.getMessage()));
            }
        }
        if (name.equals(AleppoConstants.ALEPPO_CONFIG_DESTINATION_TAG)
                && e.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_WRITER_TAG).getLength() == 0) {
            problems.add(new Problem(path, describe(e) + " has no <writer>"));
        }
        if (name.equals(AleppoConstants.ALEPPO_CONFIG_CONNECTOR_TAG)
                && e.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_DESTINATION_TAG).getLength() == 0
                && (e.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_SOURCE_TAG).getLength() > 0)) {
            problems.add(new Problem(path, describe(e) + " has no <destination>"));
        }
        NodeList children = e.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            if (children.item(i) instanceof Element child) {
                checkTree(child, problems);
            }
        }
    }

    /** An element's path: the index of each element on the way down from the root. */
    private static List<Integer> elementPath(Element e) {
        Deque<Integer> path = new ArrayDeque<>();
        for (Node n = e; n.getParentNode() instanceof Element parent; n = parent) {
            int index = 0;
            for (Node s = n.getPreviousSibling(); s != null; s = s.getPreviousSibling()) {
                if (s instanceof Element) {
                    index++;
                }
            }
            path.addFirst(index);
        }
        return List.copyOf(path);
    }

    /**
     * Convenience method to load a file into a string and pass it on to the
     * configuration loader method that takes a string as input.
     *
     * @param configfile The configuration file: a path on disk, or failing that,
     *                   a name on the classpath.
     * @return A configured and populated list of RecordConnector objects.
     */
    public ArrayList<RecordConnector> initialize(String configfile) {
        ArrayList<RecordConnector> retval = new ArrayList<>();

        if (configfile == null || configfile.trim().length() == 0) {
            retval = null;
            logger.error(AleppoMessages.getString("ConfigurationLoader.0") + configfile); //$NON-NLS-1$
        } else {
            // A file on disk if there is one by that name; otherwise one on the
            // classpath (the only place it used to look).
            String config_data;
            java.nio.file.Path onDisk = java.nio.file.Path.of(configfile);
            if (java.nio.file.Files.isRegularFile(onDisk)) {
                try {
                    config_data = java.nio.file.Files.readString(onDisk, java.nio.charset.StandardCharsets.UTF_8);
                } catch (IOException e) {
                    logger.error("Can't read " + configfile + ": " + e);
                    return null;
                }
            } else {
                config_data = MiscUtil.fileToString(configfile);
            }
            retval = initializeWithString(config_data);

        }

        return retval;
    }

    /**
     * This is the method that parses each of the source to destination flows
     * that are defined in the dataflow configuration document.
     *
     * @param n An Element object that contains the document section that
     *          defines the connector hierarchy
     * @return A RecordConeector object.
     */
    private RecordConnector createConnector(Element n) {
        RecordConnector retval = null;

        // This is the class that was defined to provide the source to
        // destination data flow. Although it could be a custom
        // class, it is typically either one of these:
        // io.github.xandoid.javapeppers.aleppo.connector.RecordConnector
        // io.github.xandoid.javapeppers.aleppo.connector.MultiplexConnector.
        //
        retval = instantiate(n, RecordConnector.class);

        if (retval != null) {

            // Now initialize the class using providing it with a TreeMap
            // of the parameters that are found for this element of the
            // configuration document.
            retval.initialize(getAttributes(n));

            // Get the properties object if it was created, so that is
            // is available to provide to other components as they are
            // initialized.
            props = retval.getProperties();
            if (props == null) {
                props = new Properties();
            }

            // The source for the dataflow will be one of three types
            // 1) An aggregator, meaning that data from multiple sources are
            // combined
            // at the beginning of the flow. The data need not be related, but
            // often is will be related by some key. This is somewhat like a
            // join
            // in a relational model.
            // 2) A concentrator, meaning that data from one source is
            // accumulated
            // for
            // a specific key and when the key changes, the record is allowed to
            // flow through the system.
            // 3) A single source (file,queue,query, UI, etc) that provides one
            // data
            // record to the data flow each time it is asked.
            //
            // There will always only be one of these types, never more than
            // one.

            // Check for aggregator. There may not be one, but that is fine.
            AggregateSource src_agg = null;
            NodeList aggsrc = n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_AGGREGATOR_TAG);
            if (aggsrc.getLength() > 0) {
                Element agg = (Element) aggsrc.item(0);
                NodeList srcs = agg.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_SOURCE_TAG);
                src_agg = createAggregator(agg, srcs);
            }

            // If there was no concentrator, then check for concentrator.
            // There may not be one, but that is also fine.
            SourceConcentrator src_conc = null;
            if (src_agg == null) {
                NodeList src = n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_CONCENTRATOR_TAG);
                if (src.getLength() > 0) {
                    Element conc = (Element) src.item(0);
                    NodeList srcs = conc.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_SOURCE_TAG);
                    if (srcs.getLength() == 0) {
                        throw new ConfigException(describe(conc) + " has no <source>");
                    }
                    src_conc = createConcentrator(conc, createSource((Element) srcs.item(0)));
                }
            }

            // Get the observers (clear out the global observer list for the other instances.
            flow_observers.clear();
            NodeList observerList = n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_OBSERVERS_TAG);
            if (observerList.item(0) != null) {
                NodeList children = observerList.item(0).getChildNodes();
                for (int i = 0; i < children.getLength(); i++) {
                    if (children.item(i).getNodeName().equals("observer")) {
                        FlowEventListener temp = createObserver(children.item(i));
                        if (temp != null) {
                            flow_observers.add(temp);
                        }
                    }
                }
            }

            // If there has not been an aggregator or concentrator found, then
            // assume we
            // just have a simple source.
            RecordSource single_src = null;
            if (src_conc == null && src_agg == null) {
                logger.debug(AleppoMessages.getString("ConfigurationLoader.2")); //$NON-NLS-1$
                NodeList onesrc = n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_SOURCE_TAG);

                // Note: As a part of the source creation, the reader and
                // parser
                // will also be created.
                if (onesrc.getLength() > 0) {
                    single_src = createSource((Element) onesrc.item(0));
                }
            }

            // Get all of the RecordProcessor classes and instantiate them in
            // the
            // order that they are listed in the configuration file.
            NodeList proclist = n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_PROCESS_TAG);
            if (proclist.item(0) != null) {
                NodeList children = proclist.item(0).getChildNodes();
                for (int i = 0; i < children.getLength(); i++) {
                    RecordProcessor p = null;
                    if (children.item(i).getNodeName().equals(AleppoConstants.ALEPPO_CONFIG_FILTER_TAG)) {
                        p = createFilter(children.item(i));
                    } else if (children.item(i).getNodeName().equals(AleppoConstants.ALEPPO_CONFIG_MONITOR_TAG)) {
                        p = createMonitor(children.item(i));
                    } else if (children.item(i).getNodeName().equals(AleppoConstants.ALEPPO_CONFIG_TRANSFORM_TAG)) {
                        p = createTransform(children.item(i));
                    } else if (children.item(i).getNodeName().equals(AleppoConstants.ALEPPO_CONFIG_ACTION_TAG)) {
                        p = createProcess(children.item(i), RecordProcessor.class);
                    }
                    if (p != null) {
                        retval.addProcess(p);
                    }
                }
            }

            ArrayList<RecordDestination> dstlist = new ArrayList<>();
            NodeList dests = n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_DESTINATION_TAG);
            for (int i = 0; i < dests.getLength(); i++) {
                Element d = (Element) dests.item(i);
                dstlist.add(createDestination(d));
                logger.debug(AleppoMessages.getString("ConfigurationLoader.3") + dstlist.get(i)); //$NON-NLS-1$
            }

            if (dstlist.isEmpty() && (src_conc != null || single_src != null || src_agg != null)) {
                throw new ConfigException(describe(n) + " has no <destination>");
            }

            if (src_conc != null) {
                logger.debug(AleppoMessages.getString("ConfigurationLoader.4")); //$NON-NLS-1$
                retval.initialize(src_conc, dstlist.remove(0));
            } else if (single_src != null) {
                logger.debug(AleppoMessages.getString("ConfigurationLoader.5")); //$NON-NLS-1$
                retval.initialize(single_src, dstlist.remove(0));
            } else if (src_agg != null) {
                logger.debug(AleppoMessages.getString("ConfigurationLoader.6")); //$NON-NLS-1$
                retval.initialize(src_agg, dstlist.remove(0));
            } else {
                logger.debug(AleppoMessages.getString("ConfigurationLoader.7")); //$NON-NLS-1$
            }

            while (dstlist.size() > 0) {
                retval.addDestination(dstlist.remove(0));
            }
        }

        return retval;
    }

    private static SourceConcentrator createConcentrator(Element conc, RecordSource src) {
        SourceConcentrator retval = instantiate(conc, SourceConcentrator.class);
        retval.setSource(src);
        return retval;
    }

    private AggregateSource createAggregator(Element agg, NodeList srcs) {
        AggregateSource retval = instantiate(agg, AggregateSource.class);
        logger.debug(AleppoMessages.getString("ConfigurationLoader.10") + srcs.getLength()); //$NON-NLS-1$
        for (int i = 0; i < srcs.getLength(); i++) {
            retval.setSource(createSource((Element) srcs.item(i)));
        }
        return retval;
    }

    private RecordSource createSource(Element n) {
        RecordSource retval = instantiate(n, RecordSource.class);

        // Build a source from a reader and a parser.
        SourceReader rdr = createReader(n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_READER_TAG));
        RecordParser prsr = createParser(n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_PARSER_TAG));
        if (rdr != null && prsr != null) {
            retval.initialize(rdr, prsr);
        } else {
            Object[] arg = new Object[1];
            if (getAttributeFromNode(n, AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FILE) != null) {
                arg[0] = getAttributeFromNode(n, AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FILE);
            }
            retval.initialize(arg);
        }
        return retval;
    }

    /**
     * A parser is a class that takes in an object is some unspecified format
     * and generates an output object is some other format. It is basically just
     * a transformer in the context of an Aleppo dataflow, but it is a special
     * case in that it is a component of a RecordSource.
     *
     * @param nl This is the NodeList object that is the Parser definition part
     *           of the configuration document.
     * @return An instance of a RecordParser object or null if one cannot be
     * instantiated
     */
    private RecordParser createParser(NodeList nl) {
        RecordParser retval = null;
        if (nl != null && nl.getLength() > 0) {

            String name = requiredClass(nl.item(0));

            logger.debug(AleppoMessages.getString("ConfigurationLoader.14") + name); //$NON-NLS-1$

            // There are currently only three formats of parsers that are
            // provided in the
            // Aleppo framework. These are a fixed format parser which
            // expects the format
            // to be specified in a separate file, a delimited format parser
            // which just
            // requires a delimiter string to be specified, and a null
            // parser which basically
            // just returns the incoming record unchanged.
            // ParserFactory builds these two (and reads the format file), so check
            // their settings first, against a throwaway instance's declaration.
            if (name.equals("io.github.xandoid.javapeppers.aleppo.parser.FixedFormatParser")) { //$NON-NLS-1$
                checkSettings(new io.github.xandoid.javapeppers.aleppo.parser.FixedFormatParser(), nl.item(0));
            } else if (name.equals("io.github.xandoid.javapeppers.aleppo.parser.DelimiterParser")) { //$NON-NLS-1$
                checkSettings(new io.github.xandoid.javapeppers.aleppo.parser.DelimiterParser(","), nl.item(0));
            }
            if (name.equals("io.github.xandoid.javapeppers.aleppo.parser.FixedFormatParser")) { //$NON-NLS-1$
                retval = ParserFactory.createParser(ParserFactory.FIXED_FORMAT_PARSER, getAttributeFromNode(nl.item(0), "file")); //$NON-NLS-1$
            } else if (name.equals("io.github.xandoid.javapeppers.aleppo.parser.DelimiterParser")) { //$NON-NLS-1$
                String filename = getAttributeFromNode(nl.item(0), "file"); //$NON-NLS-1$
                String delimiter = getAttributeFromNode(nl.item(0), "delimiter"); //$NON-NLS-1$

                if (filename == null || filename.length() == 0) {
                    logger.debug(AleppoMessages.getString("ConfigurationLoader.20")); //$NON-NLS-1$
                    retval = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, delimiter);
                } else {
                    String[] args = {delimiter, filename};
                    retval = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER, args);
                }
            } else if (name.equals("io.github.xandoid.javapeppers.aleppo.parser.NullRecordParser")) { //$NON-NLS-1$
                retval = new NullRecordParser();
                checkSettings(retval, nl.item(0));
                // Its record and field settings used to be ignored: it wasn't given them.
                retval.initialize(getAttributes(nl.item(0)));
            } else if (name.equals("io.github.xandoid.javapeppers.aleppo.parser.JSONParser")) { //$NON-NLS-1$
                retval = new JSONParser();
                checkSettings(retval, nl.item(0));
                // Set the properties object
                retval.setProperties(props);

                // Initialize based on some application specific data that
                // is passed in the document structure below the reader.
                retval.initialize(getAttributes(nl.item(0)));

            } else {
                // Any other parser class (such as JsonLinesParser), created like a
                // builder: by its no-argument constructor, then initialized with the
                // element's attributes. (Other parser classes used to be ignored.)
                RecordParser parser = instantiate(nl.item(0), RecordParser.class);
                parser.setProperties(props);
                parser.initialize(getAttributes(nl.item(0)));
                retval = parser;
            }

            // Set the global properties for this parser to use.
            if (retval != null) {
                retval.setProperties(props);
                logger.debug(AleppoMessages.getString("ConfigurationLoader.22") + retval.toString()); //$NON-NLS-1$
            } else {
                // ParserFactory has logged why (for example, a missing format file).
                throw new ConfigException(describe(nl.item(0)) + ": " + name + " couldn't be set up");
            }
        }
        return retval;
    }

    /**
     * This method attempts to instantiate an object which will read the next
     * record from the incoming data source.
     *
     * @param nl The NodeList object containing the reader definition part of
     *           the configuration file.
     * @return An instance of a SourceReader object, or a null if one cannot be
     * instantiated.
     */
    private SourceReader createReader(NodeList nl) {
        SourceReader retval = null;
        if (nl != null && nl.getLength() > 0) {
            retval = instantiate(nl.item(0), SourceReader.class);

            logger.debug(AleppoMessages.getString("ConfigurationLoader.26") + retval); //$NON-NLS-1$

            // Set the properties object
            retval.setProperties(props);

            // Initialize based on some application specific data that
            // is passed in the document structure below the reader.
            retval.initialize(getAttributes(nl.item(0)));

            // Handle some special case for a UI data source.
            if (retval instanceof UISourceReader) {
                NodeList r = ((Element) nl.item(0)).getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_RECORD);
                if (r.getLength() > 0) {
                    RecordCapsule rc = buildRecordCapsule((Element) r.item(0));
                    ((UISourceReader) retval).initialize(rc);
                }
            }

        }
        return retval;
    }

    /**
     * A Monitor is pretty much like any other processing node. There is an
     * expectation that it will always return the input record after it takes
     * what information it needs.
     *
     * @param n A Document node containing the information to configure the
     *          monitor.
     * @return An instantiated and initialized MonitorProcess or null
     */
    private MonitorProcess createMonitor(Node n) {
        return createProcess(n, MonitorProcess.class);
    }

    /**
     * Creates an observer: a FlowEventListener that will be added to each of
     * the connector's processing nodes.
     *
     * @param n The portion of the Document specifying the observer object
     * @return The listener, or null if the class can't be created or isn't a
     * FlowEventListener.
     */
    private FlowEventListener createObserver(Node n) {
        FlowEventListener retval = instantiate(n, FlowEventListener.class);
        if (retval instanceof FlowNode node) {
            node.initialize(getAttributes(n));
            node.setProperties(props);
        }
        logger.debug(AleppoMessages.getString("RecordConnector.16") + retval); //$NON-NLS-1$
        return retval;
    }

    /**
     * Creates a RecordFilter object if it is properly specified. A RecordFilter
     * may or may not return the incoming record.
     *
     * @param n The portion of the Document specifying the Filter object
     * @return A RecordFilter or null.
     */
    private RecordFilter createFilter(Node n) {
        return createProcess(n, RecordFilter.class);
    }

    // Convenience method to allow type checking of a RecordTransform
    private RecordTransform createTransform(Node n) {
        return createProcess(n, RecordTransform.class);
    }

    private RecordDestination createDestination(Element d) {
        RecordDestination retval = null;

        // Build a destination from a builder and a writer. The builder will
        // be responsible for formatting the output object in a suitable
        // manner so that the writer can output it to the final form.
        NodeList writers = d.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_WRITER_TAG);
        if (writers.getLength() == 0) {
            throw new ConfigException(describe(d) + " has no <writer>");
        }
        RecordBuilder bldr = createBuilder(d.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_BUILDER_TAG));
        DestinationWriter wrtr = createWriter(writers);

        RecordDestination dst = new RecordDestination();

        wrtr.setProperties(props);
        dst.initialize(wrtr, bldr);
        String maxrec = d.getAttribute(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_MAXROWS);
        if (maxrec != null && maxrec.length() > 0) {
            dst.setMaxRecordCount(Long.valueOf(maxrec));
        }
        retval = dst;
        return retval;
    }

    private <P extends RecordProcessor> P createProcess(Node n, Class<P> kind) {
        P retval = null;

        TreeMap<String, Object> attmap = getAttributes(n);
        P temp = instantiate(n, kind);

        logger.debug(AleppoMessages.getString("ConfigurationLoader.33") + temp); //$NON-NLS-1$

        if (flow_observers.size() > 0) {
            for (FlowEventListener flow_observer : flow_observers) {
                // System.out.println( "Adding observer:
                // "+flow_observer.getClass().toGenericString()+ " to "+
                // temp.getClass().toGenericString() );
                temp.addFlowEventListener(flow_observer);
            }
        }
        retval = temp;
        retval.setProperties(props);
        NodeList r = ((Element) n).getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_RECORD_TAG);
        if (r.getLength() > 0) {
            RecordCapsule rc = buildRecordCapsule((Element) r.item(0));
            retval.setProcessData(rc);
        }
        if (attmap != null) {
            retval.initialize(getAttributes(n));
        }

        return retval;
    }

    private DestinationWriter createWriter(NodeList nl) {
        DestinationWriter retval = null;
        String name = requiredClass(nl.item(0));
        if (name.equals("io.github.xandoid.javapeppers.aleppo.writer.FileRecordWriter")) { //$NON-NLS-1$
            retval = new FileRecordWriter();
            checkSettings(retval, nl.item(0)); // before it opens its file
            retval.setPmap(getAttributes(nl.item(0)));
            retval.setProperties(props);

            boolean opened = ((FileRecordWriter) retval).initialize(getAttributeFromNode(nl.item(0), "file"), Boolean //$NON-NLS-1$
                    .parseBoolean(getAttributeFromNode(nl.item(0), "append"))); //$NON-NLS-1$
            requireOpened(retval, nl.item(0), opened);
        } else if (name.equals("io.github.xandoid.javapeppers.aleppo.writer.SplitFileWriter")) { //$NON-NLS-1$
            retval = new SplitFileWriter();
            checkSettings(retval, nl.item(0)); // before it opens its file
            retval.setPmap(getAttributes(nl.item(0)));
            retval.setProperties(props);

            boolean opened = ((SplitFileWriter) retval).initialize(getAttributeFromNode(nl.item(0), "file"), Boolean //$NON-NLS-1$
                    .parseBoolean(getAttributeFromNode(nl.item(0), "append"))); //$NON-NLS-1$
            requireOpened(retval, nl.item(0), opened);
        } else if (name.equals("io.github.xandoid.javapeppers.aleppo.writer.GZIPDataFileWriter")) { //$NON-NLS-1$
            retval = new GZIPDataFileWriter();
            checkSettings(retval, nl.item(0)); // before it opens its file
            retval.setPmap(getAttributes(nl.item(0)));
            retval.setProperties(props);

            boolean opened = ((GZIPDataFileWriter) retval).initialize(getAttributeFromNode(nl.item(0), "file"), Boolean //$NON-NLS-1$
                    .parseBoolean(getAttributeFromNode(nl.item(0), "append"))); //$NON-NLS-1$
            requireOpened(retval, nl.item(0), opened);
        } else {
            retval = instantiate(nl.item(0), DestinationWriter.class);

            retval.setProperties(props);
            if (retval instanceof UIRecordWriter) {
                NodeList r = ((Element) nl.item(0)).getElementsByTagName("record"); //$NON-NLS-1$
                if (r.getLength() > 0) {
                    RecordCapsule rc = buildRecordCapsule((Element) r.item(0));
                    ((UIRecordWriter) retval).initialize(rc);
                }
            } else {
                retval.setPmap(getAttributes(nl.item(0)));
            }
        }

        return retval;
    }

    /**
     * Creates a record builder object. This is basically a formatting operation
     * that creates the output object that the writer processes.
     *
     * @param nl The document section that specifies the builder
     * @return A RecordBuilder instance or null.
     */
    /**
     * Stops the load if a file writer couldn't open its file. It used to be
     * run anyway, and failed on its first record with a NullPointerException.
     */
    private static void requireOpened(DestinationWriter writer, Node n, boolean opened) {
        if (!opened) {
            String why = writer.getOpenFailure();
            throw new ConfigException(describe(n) + ": " + writer.getClass().getSimpleName()
                    + " couldn't open its file" + (why == null ? "" : ": " + why));
        }
    }

    private RecordBuilder createBuilder(NodeList nl) {
        RecordBuilder retval = null;
        if (nl.getLength() == 0) {
            return null; // a destination's builder is optional
        }
        String name = requiredClass(nl.item(0));
        logger.debug(AleppoMessages.getString("ConfigurationLoader.41") + name); //$NON-NLS-1$
        if (name.equals("io.github.xandoid.javapeppers.aleppo.builder.DelimiterBuilder")) { //$NON-NLS-1$
            retval = new DelimiterBuilder(getAttributeFromNode(nl.item(0), "delimiter")); //$NON-NLS-1$
        } else if (name.equals("io.github.xandoid.javapeppers.aleppo.builder.SpecificationBuilder")) { //$NON-NLS-1$
            retval = new SpecificationBuilder(getAttributeFromNode(nl.item(0), "delimiter")); //$NON-NLS-1$
        } else if (name.equals("io.github.xandoid.javapeppers.aleppo.builder.DDLBuilder")) { //$NON-NLS-1$
            retval = new DDLBuilder(getAttributeFromNode(nl.item(0), "schema"), //$NON-NLS-1$
                    getAttributeFromNode(nl.item(0), "table")); //$NON-NLS-1$
        } else if (name.equals("io.github.xandoid.javapeppers.aleppo.builder.FixedFormatBuilder")) { //$NON-NLS-1$
            retval = new FixedFormatBuilder(getAttributeFromNode(nl.item(0), "eol")); // $NON-NLS-2$
        } else if (name.equals("io.github.xandoid.javapeppers.aleppo.builder.XMLBuilder")) { //$NON-NLS-1$
            retval = new XMLBuilder(getAttributeFromNode(nl.item(0), "rootname").toString(), //$NON-NLS-1$
                    Boolean.parseBoolean(getAttributeFromNode(nl.item(0), "dopreamble").toString())); //$NON-NLS-1$
        } else {
            retval = instantiate(nl.item(0), RecordBuilder.class);
        }

        checkSettings(retval, nl.item(0)); // before it is given them
        retval.initialize(getAttributes(nl.item(0)));
        retval.setProperties(props);
        if (retval == null) {
            logger.error(AleppoMessages.getString("ConfigurationLoader.18") //$NON-NLS-1$
                    + name);
        } else {
            logger.debug("Instantiated builder:" + retval); //$NON-NLS-1$
            retval.setProperties(props);
        }
        return retval;
    }

    /** A mistake in the config. The loader reports it and loads nothing. */
    private static final class ConfigException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        ConfigException(String message) {
            super(message);
        }
    }

    /** The elements a dataflow config may contain. */
    private static final Set<String> KNOWN_ELEMENTS = Set.of(
            AleppoConstants.ALEPPO_CONFIG_DATAFLOW_TAG, AleppoConstants.ALEPPO_CONFIG_CONNECTOR_TAG,
            AleppoConstants.ALEPPO_CONFIG_SOURCE_TAG, AleppoConstants.ALEPPO_CONFIG_AGGREGATOR_TAG,
            AleppoConstants.ALEPPO_CONFIG_CONCENTRATOR_TAG, AleppoConstants.ALEPPO_CONFIG_OBSERVERS_TAG, "observer",
            AleppoConstants.ALEPPO_CONFIG_PROCESS_TAG, AleppoConstants.ALEPPO_CONFIG_FILTER_TAG,
            AleppoConstants.ALEPPO_CONFIG_MONITOR_TAG, AleppoConstants.ALEPPO_CONFIG_TRANSFORM_TAG,
            AleppoConstants.ALEPPO_CONFIG_ACTION_TAG, AleppoConstants.ALEPPO_CONFIG_DESTINATION_TAG,
            AleppoConstants.ALEPPO_CONFIG_READER_TAG, AleppoConstants.ALEPPO_CONFIG_PARSER_TAG,
            AleppoConstants.ALEPPO_CONFIG_BUILDER_TAG, AleppoConstants.ALEPPO_CONFIG_WRITER_TAG,
            AleppoConstants.ALEPPO_CONFIG_RECORD_TAG, AleppoConstants.ALEPPO_CONFIG_FIELD_TAG);

    /** dataflow.xsd, loaded once; null if it isn't on the classpath. */
    private static final class DataflowSchema {
        static final Schema SCHEMA = load();

        private static final String COMPONENTS_XSD = "dataflow-components.xsd";

        /** A schema file next to this class, for the schema factory. */
        private static org.w3c.dom.ls.LSInput classpathSchema(String name) {
            URL url = ConfigurationLoader.class.getResource(name);
            if (url == null) {
                return null; // reported by the factory as a missing include
            }
            return new org.w3c.dom.ls.LSInput() {
                private String systemId = url.toString();

                public java.io.Reader getCharacterStream() { return null; }
                public void setCharacterStream(java.io.Reader r) { }
                public InputStream getByteStream() {
                    try {
                        return url.openStream();
                    } catch (IOException e) {
                        throw new java.io.UncheckedIOException(e);
                    }
                }
                public void setByteStream(InputStream b) { }
                public String getStringData() { return null; }
                public void setStringData(String d) { }
                public String getSystemId() { return systemId; }
                public void setSystemId(String id) { systemId = id; }
                public String getPublicId() { return null; }
                public void setPublicId(String id) { }
                public String getBaseURI() { return null; }
                public void setBaseURI(String b) { }
                public String getEncoding() { return null; }
                public void setEncoding(String e) { }
                public boolean getCertifiedText() { return false; }
                public void setCertifiedText(boolean c) { }
            };
        }

        private static Schema load() {
            URL url = ConfigurationLoader.class.getResource("dataflow.xsd");
            if (url == null) {
                logger.warn("dataflow.xsd isn't on the classpath, so configs aren't checked against it");
                return null;
            }
            try (InputStream in = url.openStream()) {
                SchemaFactory factory = SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI);
                factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
                factory.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
                factory.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
                // dataflow.xsd includes dataflow-components.xsd. External access
                // stays off: the include is served from the classpath, and only it.
                factory.setResourceResolver((type, namespace, publicId, systemId, baseUri) ->
                        systemId != null && systemId.endsWith(COMPONENTS_XSD) ? classpathSchema(COMPONENTS_XSD) : null);
                return factory.newSchema(new StreamSource(in, url.toString()));
            } catch (IOException | SAXException e) {
                logger.error("dataflow.xsd couldn't be loaded, so configs aren't checked against it: " + e);
                return null;
            }
        }
    }

    /**
     * Checks the dataflow element against dataflow.xsd. The parsed document is
     * checked (not the text again), so it sees exactly what the loader reads.
     * A schemaLocation hint in the config is ignored, and nothing is fetched.
     *
     * @throws ConfigException naming the element and what is wrong
     */
    private static void checkAgainstSchema(Element dataflow) {
        List<String> problems = new ArrayList<>();
        for (Map.Entry<Element, String> p : schemaProblems(dataflow)) {
            problems.add((p.getKey() == null ? "" : describe(p.getKey()) + ": ") + p.getValue());
        }
        if (!problems.isEmpty()) {
            // The first few, without repeats; a value error is reported twice.
            throw new ConfigException(String.join(" ", new LinkedHashSet<>(problems)
                    .stream().limit(3).toList()));
        }
    }

    /**
     * What dataflow.xsd finds wrong with the dataflow element: each problem
     * with the element it is in (null if the validator doesn't say).
     */
    private static List<Map.Entry<Element, String>> schemaProblems(Element dataflow) {
        Schema schema = DataflowSchema.SCHEMA;
        List<Map.Entry<Element, String>> problems = new ArrayList<>();
        if (schema == null) {
            return problems;
        }
        Validator validator = schema.newValidator();
        try {
            validator.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            validator.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            validator.setErrorHandler(new ErrorHandler() {
                public void warning(SAXParseException e) {
                }

                public void error(SAXParseException e) {
                    String message = e.getMessage() == null ? "" : e.getMessage();
                    // A bad attribute value is reported twice: first in terms of the
                    // schema's types, then naming the attribute. Keep the second.
                    if (message.matches("^cvc-(datatype-valid|pattern-valid|enumeration-valid)[\\w.-]*:.*")) {
                        return;
                    }
                    Map.Entry<Element, String> p = new AbstractMap.SimpleImmutableEntry<>(where(validator), plain(message));
                    if (!problems.contains(p)) {
                        problems.add(p);
                    }
                }

                public void fatalError(SAXParseException e) throws SAXParseException {
                    throw e;
                }
            });
            validator.validate(new DOMSource(dataflow));
        } catch (SAXException | IOException e) {
            problems.add(new AbstractMap.SimpleImmutableEntry<>(null, plain(e.getMessage())));
        }
        return problems;
    }

    /** The element the validator is in, or null if it doesn't say. */
    private static Element where(Validator v) {
        try {
            Object node = v.getProperty("http://apache.org/xml/properties/dom/current-element-node");
            return node instanceof Element e ? e : null;
        } catch (SAXException e) {
            return null;
        }
    }

    /** What each attribute type in dataflow.xsd accepts, for messages. */
    private static final Map<String, String> TYPE_WORDS = Map.of(
            "count", "a whole number, 0 or more",
            "flag", "true or false",
            "className", "a Java class name, such as com.example.MyWriter");

    private static final java.util.regex.Pattern BAD_VALUE = java.util.regex.Pattern.compile(
            "The value '(.*)' of attribute '([^']*)' on element '[^']*' is not valid with respect to its type, '([^']*)'\\.");

    /**
     * A schema validator's message in plain words: without its rule code
     * ("cvc-complex-type.4: "), and saying what a bad attribute value should be.
     */
    private static String plain(String message) {
        String m = message == null ? "" : message.replaceFirst("^cvc-[\\w.-]+:\\s*", "");
        java.util.regex.Matcher bad = BAD_VALUE.matcher(m);
        if (bad.matches()) {
            String should = TYPE_WORDS.getOrDefault(bad.group(3), "a valid " + bad.group(3));
            return bad.group(2) + " must be " + should + " (or a ${...} reference), not '" + bad.group(1) + "'.";
        }
        return m;
    }

    /**
     * Checks an element's attributes against the settings its component
     * declares (see {@link Configurable#settings()}): each attribute must be a
     * setting it reads, and required ones must be given. Components that don't
     * declare their settings aren't checked.
     *
     * @throws ConfigException naming the component and the setting
     */
    private static void checkSettings(Object component, Node n) {
        if (n == null || !(component instanceof Configurable configurable)) {
            return;
        }
        if (!declaresOwnSettings(component)) {
            return;
        }
        Settings settings = configurable.settings();
        if (settings == null || !settings.isDeclared()) {
            return;
        }
        String who = component.getClass().getSimpleName();
        NamedNodeMap attributes = n.getAttributes();
        for (int i = 0; i < attributes.getLength(); i++) {
            String name = attributes.item(i).getNodeName();
            if (name.equals(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_CLASS) || name.startsWith("xmlns") || name.contains(":")) {
                continue;
            }
            Optional<Settings.Setting> setting = settings.find(name);
            if (setting.isEmpty()) {
                throw new ConfigException(describe(n) + ": " + who + " has no setting '" + name + "'" + hint(name, settings));
            }
            // The value as the component will get it (references filled in), but
            // the message quotes it as written, so it never shows a secret.
            String problem = setting.get().problem(getAttributeFromNode(n, name));
            if (problem != null) {
                throw new ConfigException(describe(n) + ": " + who + "'s '" + name + "' " + problem
                        + ", not '" + attributes.item(i).getNodeValue() + "'");
            }
        }
        for (Settings.Setting s : settings.list()) {
            if (s.required() && !s.prefix() && isBlank(getAttributeFromNode(n, s.name()))) {
                throw new ConfigException(describe(n) + ": " + who + " needs a '" + s.name() + "' setting ("
                        + s.description() + ")");
            }
        }
        for (List<String> group : settings.oneOfGroups()) {
            if (group.stream().allMatch(name -> isBlank(getAttributeFromNode(n, name)))) {
                throw new ConfigException(describe(n) + ": " + who + " needs a "
                        + String.join(" or ", group.stream().map(g -> "'" + g + "'").toList()) + " setting");
            }
        }
    }

    /**
     * Whether a component's declared settings apply to it. The library's own
     * classes (loaded from the same jar as this one) may inherit their parent's list (GZIPDataFileWriter uses
     * SplitFileWriter's). Other classes only count as declared if they declare
     * settings() themselves: a subclass of NullBuilder written outside the
     * library may read settings its parent doesn't, and shouldn't be rejected
     * for them.
     */
    private static boolean declaresOwnSettings(Object component) {
        return declaresOwnSettings(component.getClass());
    }

    /** As {@link #declaresOwnSettings(Object)}, for a class (used by ComponentCatalog too). */
    static boolean declaresOwnSettings(Class<?> c) {
        // The library's classes come from the same jar (or folder) as this one.
        if (Objects.equals(codeSource(c), codeSource(ConfigurationLoader.class))) {
            return true;
        }
        try {
            return c.getMethod("settings").getDeclaringClass() == c;
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    private static Object codeSource(Class<?> c) {
        java.security.CodeSource cs = c.getProtectionDomain().getCodeSource();
        return cs == null ? null : cs.getLocation();
    }

    /** " (did you mean 'url'?)", or the settings it does take, for an unknown setting. */
    private static String hint(String name, Settings settings) {
        if (settings.list().isEmpty()) {
            return " (it takes no settings)";
        }
        String best = null;
        int bestDistance = 3; // at most two edits
        for (Settings.Setting s : settings.list()) {
            String candidate = s.prefix() ? s.name() + name.substring(Math.min(name.length(), s.name().length())) : s.name();
            int d = editDistance(name, candidate);
            if (d < bestDistance) {
                best = s.prefix() ? s.name() + "*" : s.name();
                bestDistance = d;
            }
        }
        if (best != null) {
            return " (did you mean '" + best + "'?)";
        }
        return " (its settings are " + String.join(", ", settings.list().stream()
                .map(s -> s.prefix() ? s.name() + "*" : s.name()).toList()) + ")";
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    /** Rejects any element the loader doesn't know, suggesting the nearest known one. */
    private static void checkElements(Element e) {
        if (!KNOWN_ELEMENTS.contains(e.getNodeName())) {
            String hint = closest(e.getNodeName());
            throw new ConfigException("<" + e.getNodeName() + "> at " + path(e.getParentNode())
                    + " isn't a known element" + (hint == null ? "" : " (did you mean <" + hint + ">?)"));
        }
        NodeList children = e.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            if (children.item(i) instanceof Element child) {
                checkElements(child);
            }
        }
    }

    /**
     * The known element closest in spelling, if it is close enough to be a typo.
     * Ties go to the alphabetically first, so the suggestion is always the same.
     */
    private static String closest(String name) {
        String best = null;
        int bestDistance = 3; // at most two edits
        for (String known : new TreeSet<>(KNOWN_ELEMENTS)) {
            int d = editDistance(name.toLowerCase(Locale.ROOT), known);
            if (d < bestDistance) {
                best = known;
                bestDistance = d;
            }
        }
        return best;
    }

    /**
     * Edits needed to turn a into b: inserting, deleting or changing a letter, or
     * swapping two neighbouring letters ("wirter" is one edit from "writer").
     */
    private static int editDistance(String a, String b) {
        int[][] d = new int[a.length() + 1][b.length() + 1];
        for (int i = 0; i <= a.length(); i++) {
            d[i][0] = i;
        }
        for (int j = 0; j <= b.length(); j++) {
            d[0][j] = j;
        }
        for (int i = 1; i <= a.length(); i++) {
            for (int j = 1; j <= b.length(); j++) {
                int cost = a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1;
                d[i][j] = Math.min(Math.min(d[i - 1][j] + 1, d[i][j - 1] + 1), d[i - 1][j - 1] + cost);
                if (i > 1 && j > 1 && a.charAt(i - 1) == b.charAt(j - 2) && a.charAt(i - 2) == b.charAt(j - 1)) {
                    d[i][j] = Math.min(d[i][j], d[i - 2][j - 2] + 1);
                }
            }
        }
        return d[a.length()][b.length()];
    }

    /** "dataflow/connector/destination" for a node inside a destination. */
    private static String path(Node n) {
        Deque<String> names = new ArrayDeque<>();
        for (Node p = n; p instanceof Element; p = p.getParentNode()) {
            names.addFirst(p.getNodeName());
        }
        return String.join("/", names);
    }

    /** "<writer> at dataflow/connector/destination", for messages. */
    private static String describe(Node n) {
        return "<" + n.getNodeName() + "> at " + path(n.getParentNode());
    }

    /** The element's class attribute, which must be present. */
    private static String requiredClass(Node n) {
        String name = getAttributeFromNode(n, AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_CLASS);
        if (name == null || name.isBlank()) {
            throw new ConfigException(describe(n) + " has no class attribute");
        }
        // Pre-2.0 names (com.codeondemand.javapeppers...) still work, with a warning.
        return LegacyNames.current(name.trim());
    }

    /**
     * Creates the component an element names in its class attribute.
     *
     * @throws ConfigException if there is no class attribute, the class can't
     *                         be found or created, or it isn't a {@code kind}
     */
    private static <T> T instantiate(Node n, Class<T> kind) {
        String name = requiredClass(n);
        logger.debug(AleppoMessages.getString("ConfigurationLoader.53") + name); //$NON-NLS-1$
        Object o;
        try {
            o = Class.forName(name).getDeclaredConstructor().newInstance();
        } catch (ClassNotFoundException e) {
            throw new ConfigException(describe(n) + ": class " + name + " was not found");
        } catch (NoSuchMethodException e) {
            throw new ConfigException(describe(n) + ": class " + name + " has no no-argument constructor");
        } catch (java.lang.reflect.InvocationTargetException e) {
            throw new ConfigException(describe(n) + ": class " + name + " failed to start: " + e.getCause());
        } catch (ReflectiveOperationException | LinkageError | RuntimeException e) {
            throw new ConfigException(describe(n) + ": class " + name + " couldn't be created: " + e);
        }
        if (!kind.isInstance(o)) {
            throw new ConfigException(describe(n) + ": class " + name + " is not a " + kind.getSimpleName());
        }
        // Before the component is given its settings: setting up with a
        // mistaken setting can fail, or have effects (a writer opening and
        // emptying its file) that a rejected config mustn't have.
        checkSettings(o, n);
        return kind.cast(o);
    }

    private static TreeMap<String, Object> getAttributes(Node nl) {
        TreeMap<String, Object> map = new TreeMap<>();
        NamedNodeMap attmap = nl.getAttributes();
        for (int i = 0; i < attmap.getLength(); i++) {
            String name = attmap.item(i).getNodeName();
            String value = attmap.item(i).getNodeValue();
            value = value.replace("@I_NUM@", getInstanceNumber(instance_num));
            value = value.replace("@I_CHAR@", getInstanceString(instance_num));
            map.put(name, value);
            // map.put(attmap.item(i).getNodeName(),
            // attmap.item(i).getNodeValue());
            logger.debug(AleppoMessages.getString("ConfigurationLoader.54") + attmap.item(i).getNodeName() //$NON-NLS-1$
                    + AleppoMessages.getString("ConfigurationLoader.55") + attmap.item(i).getNodeValue()); //$NON-NLS-1$
        }
        // ${env:...}, ${file:...} and other secret references.
        return SecretResolver.resolveAttributes(map);
    }

    private static String getInstanceNumber(int index) {
        String retval = "";
        if (index < 10) {
            retval = "0" + index;
        } else {
            retval = retval + index;
        }
        return retval;
    }

    private static String getInstanceString(int index) {
        String retval = "";
        String foo = "abcdefghijklmnopqrtuvwxyz";
        if (index < foo.length()) {
            retval = foo.substring(index, index + 1);
        } else {
            int idx0 = foo.length() / index;
            int idx1 = index % foo.length();
            int idx2 = index;
            retval = foo.substring(idx0, idx0 + 1);
            while (idx1 + foo.length() <= idx2) {
                retval = retval + foo.substring(idx1, idx1 + 1);
                idx1 = idx1 + 1;
                idx2 = idx2 - foo.length();
            }
        }
        return retval;
    }

    private static String getAttributeFromNode(Node nl, String name) {
        String retval = null;
        if (nl != null) {
            NamedNodeMap attmap = nl.getAttributes();
            Node n = attmap.getNamedItem(name);
            if (n != null) {
                retval = attmap.getNamedItem(name).getNodeValue();
                retval = retval.replace("@I_NUM@", getInstanceNumber(instance_num));
                retval = retval.replace("@I_CHAR@", getInstanceString(instance_num));
                // ${env:...}, ${file:...} and other secret references, as in getAttributes.
                retval = SecretResolver.resolve(retval);
            } else {
                retval = ""; //$NON-NLS-1$ (a setting left out; callers that require one check)
            }
        }
        return retval;
    }

    private static RecordCapsule buildRecordCapsule(Element n) {

        RecordCapsule retval = null;
        NamedNodeMap m = n.getAttributes();
        if (m.getNamedItem("name") != null) { //$NON-NLS-1$
            retval = new RecordCapsule(n.getAttribute("name"), null); //$NON-NLS-1$
            for (int j = 0; j < m.getLength(); j++) {
                logger.debug(m.item(j).getNodeName() + ":" //$NON-NLS-1$
                        + m.item(j).getNodeValue());
                if (!Objects.equals(m.item(j).getNodeName(), "name")) { //$NON-NLS-1$
                    retval.setMetaData(m.item(j).getNodeName(), m.item(j).getNodeValue());
                }
            }
            NodeList fields = n.getElementsByTagName(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FIELD);
            for (int i = 0; i < fields.getLength(); i++) {
                Element f = (Element) fields.item(i);
                m = f.getAttributes();
                if (m.getNamedItem(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_NAME) != null) {
                    DataCapsule dc = new DataCapsule(m.getNamedItem(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_NAME).getNodeValue(), null);
                    for (int j = 0; j < m.getLength(); j++) {
                        logger.debug(m.item(j).getNodeName() + ":" //$NON-NLS-1$
                                + m.item(j).getNodeValue());
                        if (!Objects.equals(m.item(j).getNodeName(), AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_NAME)) {
                            dc.setMetaData(m.item(j).getNodeName(), m.item(j).getNodeValue());
                        }
                    }
                    retval.addDataCapsule(dc, Boolean.valueOf(f.getAttribute(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_ISKEY)));
                }
            }
        }
        return retval;
    }

    private ArrayList<FlowEventListener> flow_observers = new ArrayList<>();
    private Properties props = null;
    private static int instance_num = 0;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("ConfigurationLoader");
}