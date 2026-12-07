package com.codeondemand.javapeppers.aleppo.common;

import com.codeondemand.javapeppers.aleppo.reader.MqttTopicMonitor;
import com.codeondemand.javapeppers.aleppo.reader.SourceReader;
import com.codeondemand.javapeppers.aleppo.reader.XMLDocReader;
import com.codeondemand.javapeppers.aleppo.writer.DestinationWriter;
import com.codeondemand.javapeppers.aleppo.writer.GZIPDataFileWriter;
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
        String pkg = kind.getPackageName();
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

    private static void assertAllDeclared(Class<?> kind) throws Exception {
        List<String> undeclared = new ArrayList<>();
        List<Class<?>> classes = builtIn(kind);
        for (Class<?> c : classes) {
            Configurable component = (Configurable) c.getDeclaredConstructor().newInstance();
            if (!component.settings().isDeclared()) {
                undeclared.add(c.getSimpleName());
            }
        }
        assertTrue(classes.size() > 5, "found " + classes);
        assertEquals(List.of(), undeclared, "built-in classes that don't declare their settings");
    }

    @Test
    void everyBuiltInWriterDeclaresItsSettings() throws Exception {
        assertAllDeclared(DestinationWriter.class);
    }

    @Test
    void everyBuiltInReaderDeclaresItsSettings() throws Exception {
        assertAllDeclared(SourceReader.class);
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
