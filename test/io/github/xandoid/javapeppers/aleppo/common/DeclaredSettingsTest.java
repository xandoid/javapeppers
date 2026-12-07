package io.github.xandoid.javapeppers.aleppo.common;

import io.github.xandoid.javapeppers.aleppo.reader.MqttTopicMonitor;
import io.github.xandoid.javapeppers.aleppo.reader.SourceReader;
import io.github.xandoid.javapeppers.aleppo.reader.XMLDocReader;
import io.github.xandoid.javapeppers.aleppo.writer.DestinationWriter;
import io.github.xandoid.javapeppers.aleppo.writer.GZIPDataFileWriter;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The built-in components declare the settings they read. */
class DeclaredSettingsTest {

    /** The concrete classes of {@code kind} in the package of {@code kind}. */
    private static List<Class<?>> builtIn(Class<?> kind) throws Exception {
        return builtIn(kind, kind.getPackageName());
    }

    /** The concrete classes of {@code kind} in package {@code pkg}. */
    private static List<Class<?>> builtIn(Class<?> kind, String pkg) throws Exception {
        // Main and test classes share package names, so look in every folder for it.
        List<File> files = new ArrayList<>();
        for (URL dir : java.util.Collections.list(kind.getClassLoader().getResources(pkg.replace('.', '/')))) {
            if (dir.getProtocol().equals("file")) {
                files.addAll(List.of(new File(dir.toURI()).listFiles()));
            }
        }
        assertTrue(!files.isEmpty(), pkg);
        List<Class<?>> found = new ArrayList<>();
        for (File f : files) {
            String name = f.getName();
            if (!name.endsWith(".class") || name.contains("$") || name.equals("package-info.class")) {
                continue;
            }
            Class<?> c = Class.forName(pkg + "." + name.substring(0, name.length() - 6));
            boolean isTest = c.getProtectionDomain().getCodeSource().getLocation().getPath().contains("test-classes");
            if (!isTest && kind.isAssignableFrom(c) && !Modifier.isAbstract(c.getModifiers()) && !c.isInterface()) {
                found.add(c);
            }
        }
        return found;
    }

    private static void assertAllDeclared(Class<?> kind, String... packages) throws Exception {
        List<String> undeclared = new ArrayList<>();
        List<Class<?>> classes = new ArrayList<>();
        if (packages.length == 0) {
            classes.addAll(builtIn(kind));
        }
        for (String pkg : packages) {
            classes.addAll(builtIn(kind, pkg));
        }
        for (Class<?> c : classes) {
            // Declared in the class or a library parent, not just Configurable's default.
            // (Checked by reflection: several parsers have no no-argument constructor.)
            if (c.getMethod("settings").getDeclaringClass() == Configurable.class) {
                undeclared.add(c.getSimpleName());
            }
        }
        assertTrue(!classes.isEmpty(), "found no " + kind.getSimpleName() + " classes");
        assertEquals(List.of(), undeclared, "built-in classes that don't declare their settings");
    }

    @Test
    void everyBuiltInWriterDeclaresItsSettings() throws Exception {
        assertAllDeclared(DestinationWriter.class);
        assertAllDeclared(DestinationWriter.class, "io.github.xandoid.javapeppers.aleppo.flowcontrol");
    }

    @Test
    void everyBuiltInReaderDeclaresItsSettings() throws Exception {
        assertAllDeclared(SourceReader.class);
        assertAllDeclared(SourceReader.class, "io.github.xandoid.javapeppers.aleppo.flowcontrol");
    }

    @Test
    void everyBuiltInParserDeclaresItsSettings() throws Exception {
        assertAllDeclared(io.github.xandoid.javapeppers.aleppo.parser.RecordParser.class);
    }

    @Test
    void everyBuiltInBuilderDeclaresItsSettings() throws Exception {
        assertAllDeclared(io.github.xandoid.javapeppers.aleppo.builder.RecordBuilder.class);
    }

    @Test
    void everyBuiltInProcessStepDeclaresItsSettings() throws Exception {
        String base = "io.github.xandoid.javapeppers.";
        assertAllDeclared(RecordProcessor.class, base + "aleppo.action", base + "aleppo.filter",
                base + "aleppo.monitor", base + "aleppo.transform", base + "aleppo.flowcontrol", base + "sambal.util");
    }

    @Test
    void everyBuiltInObserverSourceAndConnectorDeclaresItsSettings() throws Exception {
        String base = "io.github.xandoid.javapeppers.aleppo.";
        assertAllDeclared(FlowEventListener.class, base + "observer");
        assertAllDeclared(io.github.xandoid.javapeppers.aleppo.source.RecordSource.class, base + "source");
        assertAllDeclared(io.github.xandoid.javapeppers.aleppo.source.SourceConcentrator.class, base + "source");
        assertAllDeclared(io.github.xandoid.javapeppers.aleppo.connector.RecordConnector.class, base + "connector");
    }

    @Test
    void subclassesKeepTheirParentsSettings() {
        Settings monitor = new MqttTopicMonitor().settings();
        assertTrue(monitor.find("mqtt.host").isPresent() && monitor.find("omit_topic").isPresent());

        Settings doc = new XMLDocReader().settings();
        assertTrue(doc.find("file").orElseThrow().required() && doc.find("nodename").orElseThrow().required());

        assertTrue(new GZIPDataFileWriter().settings().find("splits").isPresent());
    }
}
