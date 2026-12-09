package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.FlowNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The base of parsers that take their records' layout from a format file:
 * each field's name, position, type and whether it is part of the key
 * (see {@link ParserFactory}).
 */
public abstract class LayoutRecordParser extends FlowNode implements RecordParser {

    /** Adds a field to the end of the layout. */
    public boolean addField(FieldSpecification field) {
        fields.add(field);
        return true;
    }

    /** The layout's fields, in order; the list can't be changed. */
    public List<FieldSpecification> getFields() {
        return Collections.unmodifiableList(fields);
    }

    protected ArrayList<FieldSpecification> fields = new ArrayList<>();
}
