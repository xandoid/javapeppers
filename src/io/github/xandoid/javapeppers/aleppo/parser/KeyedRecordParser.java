package io.github.xandoid.javapeppers.aleppo.parser;

import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.FlowNode;
import io.github.xandoid.javapeppers.aleppo.common.KeySpecification;

import java.util.ArrayList;

/**
 * The base of parsers that know their records' fields (from a format file):
 * their positions, types and which of them make up the key.
 */
public abstract class KeyedRecordParser extends FlowNode implements RecordParser {

    public boolean addField(FieldSpecification field) {
        fields.add(field);
        return true;
    }

    public boolean addKeySpecification(KeySpecification s) {
        boolean retval = false;
        if (s != null) {
            if (keyspecs == null) {
                keyspecs = new ArrayList<>();
            }
            keyspecs.add(s);
            retval = true;
        }
        return retval;
    }

    protected boolean isKeyField(int pos) {
        boolean retval = false;
        if (keyspecs != null) {
            for (KeySpecification keyspec : keyspecs) {
                if (pos == keyspec.getField_position()) {
                    retval = true;
                    break;
                }
            }
        }
        return retval;
    }

    protected ArrayList<FieldSpecification> fields = new ArrayList<>();

    private ArrayList<KeySpecification> keyspecs = null;
}
