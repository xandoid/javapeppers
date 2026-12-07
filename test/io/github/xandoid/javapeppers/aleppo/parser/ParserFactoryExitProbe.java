package io.github.xandoid.javapeppers.aleppo.parser;

/**
 * Run in a separate JVM by ParsersTest: asks ParserFactory for a parser whose
 * format file doesn't exist, and reports whether the call returned. (If
 * ParserFactory calls System.exit, this JVM ends with that status instead.)
 */
public final class ParserFactoryExitProbe {

    private ParserFactoryExitProbe() {
    }

    public static void main(String[] args) {
        RecordParser p = ParserFactory.createParser(ParserFactory.DELIMITED_PARSER,
                new String[]{",", "/no/such/dir/format.txt"});
        System.out.println("returned " + (p == null ? "null" : p.getClass().getSimpleName()));
    }
}
