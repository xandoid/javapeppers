package io.github.xandoid.javapeppers.aleppo.parser;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

import javax.json.Json;
import javax.json.JsonException;
import javax.json.JsonNumber;
import javax.json.JsonObject;
import javax.json.JsonReader;
import javax.json.JsonString;
import javax.json.JsonValue;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.StringTokenizer;

/**
 * Parses one line of JSON Lines (https://jsonlines.org), a single JSON
 * object, into a RecordCapsule with one field per member, in the order the
 * members appear. Reads what JsonLinesBuilder writes.
 * <p>
 * Values are converted to Java types:
 * <ul>
 * <li>A string is a String, and true and false are Booleans.</li>
 * <li>A whole number is an Integer, a Long or a BigInteger, whichever is
 * the smallest that holds it. Any other number is a BigDecimal, so it is
 * exact.</li>
 * <li>null is a null value.</li>
 * <li>A nested object or array is its JSON text, as a String.</li>
 * </ul>
 * Parameter, as an attribute of the parser element in a dataflow config:
 * {@code fields}, a "|"-separated list of the members to read, in that order.
 * A listed member the line doesn't have becomes a null field, so every record
 * has the same fields. Without it, every member is read.
 * <p>
 * A blank line, or a line that isn't a JSON object, returns null, which ends
 * the input (a source stops at the first record it can't parse). A line that
 * isn't valid JSON is logged as an error with its text, so it can be found.
 */
public class JsonLinesParser extends NullRecordParser {

    @Override
    public boolean doInitialization() {
        if (pmap != null && pmap.get("fields") != null) {
            fieldList = new ArrayList<>();
            StringTokenizer stok = new StringTokenizer(pmap.get("fields").toString(), "|");
            while (stok.hasMoreTokens()) {
                fieldList.add(stok.nextToken().trim());
            }
        }
        return true;
    }

    @Override
    public RecordCapsule parseRecord(Object input) {
        if (input == null) {
            return null;
        }
        String line = input.toString();
        if (line.startsWith("﻿")) {
            line = line.substring(1); // a byte order mark at the start of a file
        }
        if (line.isBlank()) {
            return null;
        }

        JsonValue value;
        try (JsonReader reader = Json.createReader(new StringReader(line))) {
            value = reader.readValue();
        } catch (JsonException e) {
            logger.error("Not valid JSON (" + e.getMessage() + "): " + line);
            return null;
        }
        if (value.getValueType() != JsonValue.ValueType.OBJECT) {
            logger.error("Not a JSON object: " + line);
            return null;
        }

        JsonObject obj = value.asJsonObject();
        RecordCapsule retval = new RecordCapsule("record", "record");
        if (fieldList == null) {
            for (Map.Entry<String, JsonValue> member : obj.entrySet()) {
                retval.addDataCapsule(new DataCapsule(member.getKey(), toJava(member.getValue())), false);
            }
        } else {
            for (String name : fieldList) {
                retval.addDataCapsule(new DataCapsule(name, toJava(obj.get(name))), false);
            }
        }
        return retval;
    }

    private static Object toJava(JsonValue json) {
        if (json == null) {
            return null;
        }
        return switch (json.getValueType()) {
            case STRING -> ((JsonString) json).getString();
            case NUMBER -> number((JsonNumber) json);
            case TRUE -> Boolean.TRUE;
            case FALSE -> Boolean.FALSE;
            case NULL -> null;
            default -> json.toString(); // a nested object or array, as JSON text
        };
    }

    private static Object number(JsonNumber n) {
        if (!n.isIntegral()) {
            return n.bigDecimalValue();
        }
        try {
            return n.intValueExact();
        } catch (ArithmeticException notAnInt) {
            try {
                return n.longValueExact();
            } catch (ArithmeticException notALong) {
                return n.bigIntegerValueExact();
            }
        }
    }

    private List<String> fieldList = null;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("JsonLinesParser");

    /** The settings this parser reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("fields", "the members to read, in this order, separated by |"));
    }
}
