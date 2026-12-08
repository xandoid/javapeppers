package io.github.xandoid.javapeppers.aleppo.transform;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;

/**
 * Fills in a template (the file setting) from each record: each @NAME@ is
 * replaced by the value of the field NAME. The result goes in the field named
 * by output_tag, in a new record, or added to the input record if append is
 * yes.
 */
public class TemplateTransform extends RecordTransform {

    @Override
    public RecordCapsule doTransform(RecordCapsule input) {
        RecordCapsule retval = input;
        if (pmap.containsKey("append") && pmap.get("append").toString().trim().equalsIgnoreCase("yes")) {
            retval = input;
        } else {
            retval = new RecordCapsule("record", null);
        }

        String temp = new String(template);
        for (int i = 0; i < input.getFieldCount(); i++) {
            DataCapsule dc = input.getField(i);
            if (!dc.isNull()) {

                String name = "@" + dc.getName().trim() + "@";
                if (temp.contains(name)) {
                    temp = temp.replace(name, dc.getData().toString());
                }
            }
        }
        retval.addDataCapsule(new DataCapsule(output_tag, temp), false);

        return retval;
    }

    @Override
    public boolean doInitialization() {
        boolean retval = false;
        if (pmap.containsKey("file") && pmap.containsKey("output_tag")) {
            template = MiscUtil.fileToString((String) pmap.get("file"));
            output_tag = pmap.get("output_tag").toString();
            if (template != null && output_tag != null) {
                retval = true;
            }
        }
        return retval;
    }

    protected String template = null;
    protected String output_tag = null;

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("file", "the template file").file(),
                required("output_tag", "the field to put the result in"),
                optional("append", "yes to append to the field").oneOf("yes", "no"));
    }
}
