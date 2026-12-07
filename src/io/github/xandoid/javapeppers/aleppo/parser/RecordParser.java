/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

import java.util.Properties;
import java.util.TreeMap;

public interface RecordParser {

    RecordCapsule parseRecord(Object input);

    void setProperties(Properties props);

    boolean initialize(TreeMap<String, Object> attributes);
}
