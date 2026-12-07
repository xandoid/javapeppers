package io.github.xandoid.javapeppers.aleppo.testsupport;

import io.github.xandoid.javapeppers.aleppo.reader.SourceReader;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

/** Helpers for driving SourceReaders in tests. */
public final class Readers {

    private Readers() {
    }

    /** A parameter map from alternating keys and values, as a config element's attributes would give. */
    public static TreeMap<String, Object> params(String... keysAndValues) {
        TreeMap<String, Object> map = new TreeMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put(keysAndValues[i], keysAndValues[i + 1]);
        }
        return map;
    }

    /**
     * Calls read() until it returns null, giving up after {@code limit} reads
     * so a reader that never signals the end can't hang the test.
     */
    public static List<Object> readAll(SourceReader reader, int limit) {
        List<Object> out = new ArrayList<>();
        for (int i = 0; i < limit; i++) {
            Object o = reader.read();
            if (o == null) {
                return out;
            }
            out.add(o);
        }
        throw new AssertionError("reader still returning data after " + limit + " reads: " + out);
    }

    public static List<Object> readAll(SourceReader reader) {
        return readAll(reader, 1000);
    }
}
