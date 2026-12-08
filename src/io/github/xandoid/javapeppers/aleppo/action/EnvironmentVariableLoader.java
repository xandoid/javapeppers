package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

import java.util.StringTokenizer;

/**
 * Adds environment variables to each record, and to the connector's
 * properties: the varlist setting names them, separated by '|'. They are read
 * for every record, in case they change between records.
 */
public class EnvironmentVariableLoader extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {

        // Load every time - since there may be cases where environment variables are manipulated
        // between records.
        if (pmap.containsKey("varlist")) {
            String varlist = (String) pmap.get("varlist");
            StringTokenizer foo = new StringTokenizer(varlist, "|");
            while (foo.hasMoreTokens()) {
                String temp = foo.nextToken();
                String val = System.getenv(temp);
                // create both upper and lower case values of this variable.
                if (val != null) {
                    input.addDataCapsule(new DataCapsule(temp, val), false);
                }
                if (props != null && val != null) {
                    props.setProperty(temp, val);
                }
            }
        }
        return input;
    }

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("varlist", "the environment variables to load into the properties, separated by |"));
    }
}
