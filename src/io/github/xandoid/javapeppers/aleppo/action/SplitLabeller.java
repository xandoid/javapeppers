package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

/**
 * Numbers records across a number of splits, round-robin: each record gets a
 * field (split_label, "split" by default) holding 1, 2, ... up to split_count,
 * then 1 again. A SplitFileWriter can then spread them across files.
 */
public class SplitLabeller extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        input.addDataCapsule(new DataCapsule(split_field, split_value), false);
        if (split_value < splits) {
            split_value = split_value + 1;
        } else {
            split_value = 1;
        }
        return input;
    }

    @Override
    public boolean doInitialization() {

        // Allow customization of the field that is used for storing the split.
        if (pmap.containsKey("split_label")) {
            split_field = (String) pmap.get("split_label");
        }
        if (pmap.containsKey("split_count")) {
            String temp = (String) pmap.get("split_count");
            if (temp != null && temp.length() > 0) {
                splits = Integer.parseInt(temp);
            }
        }

        return true;
    }

    // Default the name of the field for holding the split number to 'split'
    private String split_field = "split";

    // Default number of splits to 1
    private int splits = 1;

    // Start with split value of 0
    private int split_value = 1;

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("split_label", "the name of the field holding each record's split number"),
                optional("split_count", "how many splits to number records across").count());
    }
}
