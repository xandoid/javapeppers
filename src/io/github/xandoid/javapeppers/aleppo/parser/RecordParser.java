package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

import java.util.Properties;
import java.util.TreeMap;

/**
 * Turns what a reader read into a record. The parser of a source is set up
 * from the attributes of its parser element in a dataflow config.
 */
public interface RecordParser {

    RecordCapsule parseRecord(Object input);

    void setProperties(Properties props);

    boolean initialize(TreeMap<String, Object> attributes);
}
