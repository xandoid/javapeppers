package io.github.xandoid.javapeppers.aleppo.reader;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import org.apache.logging.log4j.LogManager;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.StringTokenizer;
import java.util.stream.Stream;

/**
 * Lists a folder (the root setting), one entry per read, sorted: files (with
 * list_files, and only those with the given extensions) and folders (with
 * list_dirs), including subfolders with recurse.
 */
public class FileTreeReader extends SourceReader {

    @Override
    public boolean close() {
        return true;
    }

    @Override
    public boolean reset() {
        doInitialization();
        return true;
    }

    @Override
    public Object read() {

        if (!initialized) {
            initialized = doInitialization();
        }
        // The listing is already filtered, so every entry is returned; null
        // means the listing is exhausted.
        return ifiles != null && ifiles.hasNext() ? ifiles.next() : null;
    }

    @Override
    public boolean doInitialization() {

        if (pmap.containsKey("root")) {
            root = (String) pmap.get("root");
        }
        if (pmap.containsKey("extensions")) {
            String temp = (String) pmap.get("extensions");
            StringTokenizer stok = new StringTokenizer(temp, "|");
            extensions = new String[stok.countTokens()];
            int i = 0;
            while (stok.hasMoreTokens()) {
                extensions[i++] = stok.nextToken();
            }
        }
        if (pmap.containsKey("list_dirs")) {
            listDirs = Boolean.parseBoolean((String) pmap.get("list_dirs"));
        }
        if (pmap.containsKey("list_files")) {
            listFiles = Boolean.parseBoolean((String) pmap.get("list_files"));
        }

        if (pmap.containsKey("recurse")) {
            recurse = Boolean.parseBoolean((String) pmap.get("recurse"));
        }
        logger.debug(root + "|" + listDirs + "|" + listFiles + "|" + recurse + "|" + Arrays.toString(extensions));
        if (root != null && new File(root).isDirectory()) {
            ifiles = list(Path.of(root)).iterator();
        } else {
            logger.error("Cannot list files: " + root + " is not a directory");
            ifiles = Collections.emptyIterator();
        }

        initialized = true;
        return true;
    }

    /**
     * The entries under {@code dir} (not including it), sorted: files when
     * list_files is set and their extension matches (any file if no
     * extensions were given), and directories when list_dirs is set.
     */
    private List<File> list(Path dir) {
        int depth = recurse ? Integer.MAX_VALUE : 1;
        try (Stream<Path> paths = Files.walk(dir, depth)) {
            return paths.filter(p -> !p.equals(dir))
                    .filter(p -> Files.isDirectory(p) ? listDirs : listFiles && hasExtension(p))
                    .map(p -> p.toFile().getAbsoluteFile())
                    .sorted()
                    .toList();
        } catch (IOException | UncheckedIOException e) {
            logger.error("Cannot list files under " + dir + ": " + e);
            return List.of();
        }
    }

    private boolean hasExtension(Path file) {
        if (extensions == null) {
            return true;
        }
        String name = file.getFileName().toString();
        for (String ext : extensions) {
            if (name.endsWith("." + ext)) {
                return true;
            }
        }
        return false;
    }

    private boolean initialized = false;
    private String root = null;
    private String[] extensions = null;
    private boolean recurse = false;
    Collection<File> f = null;
    Iterator<File> ifiles = null;
    private boolean listDirs = false;
    private boolean listFiles = true;
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("FileTreeReader");

    /** The settings this reader reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("root", "the folder to list").folder(),
                optional("extensions", "only files with these extensions, separated by |"),
                optional("list_files", "true to list files").flag(),
                optional("list_dirs", "true to list folders").flag(),
                optional("recurse", "true to include subfolders").flag());
    }
}
