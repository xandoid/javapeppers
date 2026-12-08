package io.github.xandoid.javapeppers.aleppo.parser;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

import javax.json.Json;
import javax.json.JsonObject;
import javax.json.JsonString;
import javax.json.JsonValue;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.StringTokenizer;

/**
 * Parses a JSON object into a record: the fields setting names the members to
 * read (separated by '|'). With doTS, a timestamp is added.
 */
public class JSONParser extends NullRecordParser {

    @Override
    public RecordCapsule parseRecord(Object input) {
        if (!initialized) {
            initialized = doInitialization();
        }
        RecordCapsule retval = new RecordCapsule("Record_0", false);

        if (input instanceof String) {
            logger.debug(input.toString());
            logger.debug(fieldList.toString());
            JsonObject message_obj = Json.createReader(new StringReader((String) input)).readObject();
            for (String foo : fieldList) {
                if (message_obj.containsKey(foo)) {
                    // Strings as their text; numbers and booleans as their JSON
                    // text; null as null. (getJsonString threw on non-strings.)
                    JsonValue json = message_obj.get(foo);
                    String value = switch (json.getValueType()) {
                        case STRING -> ((JsonString) json).getString();
                        case NULL -> null;
                        default -> json.toString();
                    };
                    retval.addDataCapsule(new DataCapsule(foo, value), false);
                } else {
                    logger.error("Specified field: " + foo + " not found in message.");
                }
            }
        }

        return retval;
    }

    public boolean doInitialization() {
        if (pmap.containsKey("fields")) {
            StringTokenizer stok = new StringTokenizer((String) pmap.get("fields"), "|");
            while (stok.hasMoreTokens()) {
                fieldList.add(stok.nextToken());
            }
        }
        if (pmap.containsKey("doTS")) {
            doTS = Boolean.parseBoolean((String) pmap.get("doTS"));
        }

        if (pmap.containsKey("outputField")) {
            outputField = (String) pmap.get("outputField");
        }
        initialized = true;
        return true;
    }


    private ArrayList<String> fieldList = new ArrayList<>();
    private String outputField = null;
    private boolean doTS = false;
    private boolean initialized = false;
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("JSONParser");


    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("fields", "the members to read, separated by |"),
                optional("doTS", "true to add a timestamp", "false").flag(),
                optional("outputField", "the field to put the result in"));
    }
}
