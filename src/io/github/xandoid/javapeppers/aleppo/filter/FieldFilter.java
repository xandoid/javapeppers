package io.github.xandoid.javapeppers.aleppo.filter;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;

import java.util.ArrayList;

/**
 * Passes a record if the value of one of its fields is one of a list of
 * values, and drops it otherwise.
 * <p>
 * The field setting names the field, and values lists the values that pass,
 * separated by the delim setting ('|' by default). A record without the field,
 * or with a null value, is dropped.
 *
 * @author gfa
 */
public class FieldFilter extends RecordFilter {

    @Override
    protected RecordCapsule filterRecord(RecordCapsule input) {
        RecordCapsule retval = null;

        if (pmap.containsKey("field") && pmap.containsKey("values")) {
            String field = (String) pmap.get("field");
            String values = (String) pmap.get("values");
            values = MiscUtil.mapString(props, values, "%");
            String delim = "|";
            if (pmap.containsKey("delim")) {
                delim = (String) pmap.get("delim");
            }
            ArrayList<String> foo = MiscUtil.StringToList(values, delim);

            if (input.getField(field) != null && !input.getField(field).isNull()) {
                String temp = input.getField(field).getData().toString();
                if (foo.contains(temp)) {
                    retval = input;
                }
            }
        }
        return retval;
    }

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("field", "the field to test"),
                optional("values", "the values that pass, separated by delim"),
                optional("delim", "the separator in values", "|"));
    }
}
