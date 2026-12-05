package com.codeondemand.javapeppers.aleppo.reader;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.readAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** FileTreeReader returns the files under a root directory, one File per read. */
class FileTreeReaderTest {

    @TempDir
    Path root;

    @BeforeEach
    void tree() throws IOException {
        Files.writeString(root.resolve("a.txt"), "a");
        Files.writeString(root.resolve("b.csv"), "b");
        Files.createDirectories(root.resolve("sub"));
        Files.writeString(root.resolve("sub/c.txt"), "c");
    }

    private Set<String> names(FileTreeReader reader) {
        return readAll(reader).stream()
                .map(f -> root.relativize(((File) f).toPath()).toString().replace(File.separatorChar, '/'))
                .collect(Collectors.toSet());
    }

    private FileTreeReader open(String... extra) {
        String[] kv = new String[extra.length + 2];
        kv[0] = "root";
        kv[1] = root.toString();
        System.arraycopy(extra, 0, kv, 2, extra.length);
        FileTreeReader reader = new FileTreeReader();
        reader.initialize(params(kv));
        return reader;
    }

    @Test
    void listsTheFilesWithTheGivenExtensions() {
        assertEquals(Set.of("a.txt"), names(open("extensions", "txt")));
    }

    @Test
    void acceptsSeveralExtensions() {
        assertEquals(Set.of("a.txt", "b.csv"), names(open("extensions", "txt|csv")));
    }

    @Test
    void recursesIntoSubdirectoriesWhenAsked() {
        assertEquals(Set.of("a.txt", "sub/c.txt"), names(open("extensions", "txt", "recurse", "true")));
    }

    @Test
    void returnsAbsoluteFiles() {
        Object first = open("extensions", "txt").read();

        assertEquals(true, ((File) first).isAbsolute());
    }

    @Disabled("Bug: without an extensions parameter, doInitialization() throws a "
            + "NullPointerException building a debug message (extensions[0]), so the "
            + "reader can't list every file.")
    @Test
    void withoutExtensionsEveryFileIsListed() {
        assertEquals(Set.of("a.txt", "b.csv"), names(open()));
    }

    @Disabled("Bug: list_dirs never returns directories, because the file listing it "
            + "draws from (FileUtils.listFiles) contains only files. With list_files=false "
            + "the first read returns null, which ends the flow at once.")
    @Test
    void listDirsReturnsDirectories() {
        assertEquals(Set.of("sub"), names(open("extensions", "txt", "recurse", "true",
                "list_dirs", "true", "list_files", "false")));
    }
}
