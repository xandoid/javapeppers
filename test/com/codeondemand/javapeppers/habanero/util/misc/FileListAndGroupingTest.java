package com.codeondemand.javapeppers.habanero.util.misc;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** GetFileList (directory listings by name prefix) and BuildGroupingTable (connected groups). */
class FileListAndGroupingTest {

    @TempDir
    Path dir;

    private void files(String... names) throws IOException {
        for (String n : names) {
            Files.writeString(dir.resolve(n), n);
        }
        Files.createDirectories(dir.resolve("subdir"));
    }

    private static List<String> names(Iterator<String> it) {
        List<String> out = new ArrayList<>();
        it.forEachRemaining(p -> out.add(new File(p).getName()));
        return out;
    }

    // ---- GetFileList ------------------------------------------------------------------

    @Test
    void listsTheFilesInADirectorySorted() throws IOException {
        files("b.txt", "a.txt");
        GetFileList l = new GetFileList();
        l.setFile_dir(dir.toString());

        assertEquals(List.of("a.txt", "b.txt"), names(l.getList()));
    }

    @Test
    void canIncludeDirectories() throws IOException {
        files("a.txt");
        GetFileList l = new GetFileList();
        l.setFile_dir(dir.toString());
        l.setGetDirectories(true);

        assertEquals(List.of("a.txt", "subdir"), names(l.getList()));
    }

    @Test
    void aPatternSetWithTheSetterSelectsByPrefix() throws IOException {
        files("report-1.csv", "report-2.csv", "notes.txt");
        GetFileList l = new GetFileList();
        l.setFile_dir(dir.toString());
        l.setFile_pattern("report");

        assertEquals(List.of("report-1.csv", "report-2.csv"), names(l.getList()));
    }

    @Disabled("Bug: the GetFileList(dir, pattern) constructor never stores the pattern (it "
            + "tests the still-null field instead of the parameter), so every file is listed. "
            + "SendMail uses this constructor for mail.attachment.pattern, so it attaches "
            + "every file in the directory.")
    @Test
    void thePatternGivenToTheConstructorSelectsByPrefix() throws IOException {
        files("report-1.csv", "report-2.csv", "notes.txt");

        assertEquals(List.of("report-1.csv", "report-2.csv"),
                names(new GetFileList(dir.toString(), "report").getList()));
    }

    // ---- BuildGroupingTable -----------------------------------------------------------

    private static Set<Set<String>> groups(TreeMap<Integer, HashSet<String>> map) {
        return new HashSet<>(map.values());
    }

    @Test
    void groupsConnectedIds() {
        BuildGroupingTable t = new BuildGroupingTable();
        t.addAssociations("a", "b");
        t.addAssociations("b", "c");
        t.addAssociations("x", "y");

        assertEquals(Set.of(Set.of("a", "b", "c"), Set.of("x", "y")), groups(t.buildGroups()));
    }

    @Disabled("Bug: BuildGroupingTable remembers which ids it has processed across calls, "
            + "and reset() doesn't clear that, so calling buildGroups() again, or grouping "
            + "again after reset(), returns no groups for ids already seen.")
    @Test
    void groupsCanBeBuiltAgain() {
        BuildGroupingTable t = new BuildGroupingTable();
        t.addAssociations("a", "b");
        t.buildGroups();

        assertEquals(Set.of(Set.of("a", "b")), groups(t.buildGroups()), "a second call");

        t.reset();
        t.addAssociations("a", "b");
        assertEquals(Set.of(Set.of("a", "b")), groups(t.buildGroups()), "after reset");
    }
}
