package io.github.xandoid.javapeppers.testsupport;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

/**
 * Writes a text file to the root of the test classpath, for code that loads
 * files with ClassLoader.getSystemResource (templates, translation tables,
 * XSLT stylesheets). Deleted on close:
 * <pre>
 * try (ClasspathFile xsl = ClasspathFile.write(".xsl", stylesheet)) {
 *     transform.initialize(params("file", xsl.name()));
 * }
 * </pre>
 */
public final class ClasspathFile implements AutoCloseable {

    private final Path path;

    private ClasspathFile(Path path) {
        this.path = path;
    }

    public static ClasspathFile write(String suffix, String content) {
        try {
            Path root = Path.of(ClasspathFile.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            Path file = root.resolve("test-file-" + UUID.randomUUID() + suffix);
            Files.writeString(file, content);
            return new ClasspathFile(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The name to load the file by. */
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
