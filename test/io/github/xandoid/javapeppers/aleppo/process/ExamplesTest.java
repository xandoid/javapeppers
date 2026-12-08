package io.github.xandoid.javapeppers.aleppo.process;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every config in examples/ passes ConfigurationLoader.check, so a library
 * change that would break one fails the build. (Configs in examples/incoming/
 * are old ones waiting for review, and aren't checked.)
 */
class ExamplesTest {

    private static final Path EXAMPLES = Path.of("examples");

    private static List<Path> examples() throws IOException {
        try (Stream<Path> files = Files.list(EXAMPLES)) {
            return files.filter(f -> f.toString().endsWith(".xml")).sorted().toList();
        }
    }

    @TestFactory
    Stream<DynamicTest> everyExampleChecksClean() throws IOException {
        return examples().stream().map(file -> DynamicTest.dynamicTest(file.getFileName().toString(), () -> {
            String config = Files.readString(file, StandardCharsets.UTF_8);

            List<ConfigurationLoader.Problem> problems = ConfigurationLoader.check(config);

            assertEquals(List.of(), problems, file + " has problems");
        }));
    }

    @Test
    void everyExampleIsListedInTheReadme() throws IOException {
        String readme = Files.readString(EXAMPLES.resolve("README.md"), StandardCharsets.UTF_8);
        List<Path> examples = examples();

        assertTrue(!examples.isEmpty(), "there are examples");
        for (Path file : examples) {
            assertTrue(readme.contains("](" + file.getFileName() + ")"), file.getFileName() + " isn't in examples/README.md");
        }
    }

    @Test
    void exampleInputsExist() throws IOException {
        for (Path file : examples()) {
            String config = Files.readString(file, StandardCharsets.UTF_8);
            java.util.regex.Matcher m = java.util.regex.Pattern.compile("file=\"(examples/data/[^\"]+)\"").matcher(config);
            while (m.find()) {
                assertTrue(Files.isRegularFile(Path.of(m.group(1))), file.getFileName() + " reads " + m.group(1) + ", which is missing");
            }
        }
    }

    @Test
    void aConfigLoadsFromItsPathOnDisk() {
        // Configs used to be found only on the classpath, so a path like this one failed.
        List<io.github.xandoid.javapeppers.aleppo.connector.RecordConnector> connectors =
                new ConfigurationLoader().initialize("examples/csv-to-json-lines.xml");

        assertTrue(connectors != null && connectors.size() == 1, "loaded from disk");
    }
}
