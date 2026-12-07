package io.github.xandoid.javapeppers.testsupport;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.UUID;

/**
 * Writes an XML properties file to the root of the test classpath, for code
 * that loads properties with MiscUtil.loadXMLPropertiesFile (which only looks
 * on the classpath, never at a file path). Deleted on close:
 * <pre>
 * try (ClasspathProperties file = ClasspathProperties.write(props)) {
 *     launcher.initialize(file.name());
 * }
 * </pre>
 */
public final class ClasspathProperties implements AutoCloseable {

    private final Path path;

    private ClasspathProperties(Path path) {
        this.path = path;
    }

    public static ClasspathProperties write(Properties props) {
        try {
            Path root = Path.of(ClasspathProperties.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            Path file = root.resolve("test-props-" + UUID.randomUUID() + ".xml");
            try (OutputStream out = Files.newOutputStream(file)) {
                props.storeToXML(out, null);
            }
            return new ClasspathProperties(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    public static ClasspathProperties write(String... keysAndValues) {
        Properties props = new Properties();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            props.setProperty(keysAndValues[i], keysAndValues[i + 1]);
        }
        return write(props);
    }

    /** The name to pass to MiscUtil.loadXMLPropertiesFile. */
    public String name() {
        return path.getFileName().toString();
    }

    @Override
    public void close() {
        try {
            Files.deleteIfExists(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
