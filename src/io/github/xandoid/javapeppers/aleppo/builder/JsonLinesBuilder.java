package io.github.xandoid.javapeppers.aleppo.builder;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

import javax.json.Json;
import javax.json.JsonObjectBuilder;
import javax.json.JsonValue;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.StringTokenizer;

/**
 * Converts a RecordCapsule into one line of JSON Lines (https://jsonlines.org):
 * a single JSON object, with one member per field, followed by "\n". Use it
 * with JsonLinesParser to read such files back.
 * <p>
 * Values keep their JSON types:
 * <ul>
 * <li>Integers, BigInteger and BigDecimal are numbers. Doubles and floats are
 * numbers too, except NaN and infinities, which JSON can't express and are
 * written as strings ("NaN", "Infinity").</li>
 * <li>Booleans are true or false, and null is null.</li>
 * <li>Dates and times are ISO 8601 strings: a java.sql.Timestamp as
 * "2021-06-15T15:30:45", a java.sql.Date as "2021-06-15", another
 * java.util.Date as an instant in UTC ("2021-06-15T13:30:45Z").</li>
 * <li>byte arrays are base64 strings, and anything else is its toString().</li>
 * </ul>
 * Members are in the record's field order. Text is escaped as JSON requires,
 * so a value with a line break can't split the line.
 * <p>
 * Parameter, as an attribute of the builder element in a dataflow config:
 * {@code fields}, a "|"-separated list of the fields to write, in that order.
 * A listed field the record doesn't have is written as null. Without it,
 * every field is written.
 * <p>
 * JSON Lines has no header row, so buildHeader() returns "" (writers skip it).
 */
public class JsonLinesBuilder extends RecordBuilder {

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

    /** @return the record as one JSON object followed by "\n" */
    @Override
    public Object buildRecord(RecordCapsule r) {
        JsonObjectBuilder obj = Json.createObjectBuilder();
        if (fieldList == null) {
            for (int i = 0; i < r.getFieldCount(); i++) {
                DataCapsule field = r.getField(i);
                add(obj, field.getName(), field.isNull() ? null : field.getData());
            }
        } else {
            for (String name : fieldList) {
                DataCapsule field = r.getField(name);
                add(obj, name, field == null || field.isNull() ? null : field.getData());
            }
        }
        return obj.build().toString() + "\n";
    }

    /** @return "": JSON Lines files have no header */
    @Override
    public Object buildHeader(RecordCapsule r) {
        return "";
    }

    private static void add(JsonObjectBuilder obj, String name, Object value) {
        if (value == null) {
            obj.addNull(name);
        } else if (value instanceof Boolean b) {
            obj.add(name, b);
        } else if (value instanceof Integer || value instanceof Long
                || value instanceof Short || value instanceof Byte) {
            obj.add(name, ((Number) value).longValue());
        } else if (value instanceof BigInteger bi) {
            obj.add(name, bi);
        } else if (value instanceof BigDecimal bd) {
            obj.add(name, bd);
        } else if (value instanceof Double || value instanceof Float) {
            double d = ((Number) value).doubleValue();
            if (Double.isFinite(d)) {
                // Through the decimal text, so 0.1f is 0.1, not 0.10000000149011612.
                obj.add(name, new BigDecimal(value.toString()));
            } else {
                obj.add(name, value.toString());
            }
        } else if (value instanceof java.sql.Timestamp ts) {
            obj.add(name, ts.toLocalDateTime().toString());
        } else if (value instanceof java.sql.Date || value instanceof java.sql.Time) {
            obj.add(name, value.toString());
        } else if (value instanceof java.util.Date d) {
            obj.add(name, d.toInstant().toString());
        } else if (value instanceof TemporalAccessor) {
            obj.add(name, value.toString());
        } else if (value instanceof byte[] bytes) {
            obj.add(name, Base64.getEncoder().encodeToString(bytes));
        } else if (value instanceof JsonValue json) {
            obj.add(name, json);
        } else {
            obj.add(name, value.toString());
        }
    }

    private List<String> fieldList = null;

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("fields", "the fields to write, in this order, separated by |"));
    }
}
