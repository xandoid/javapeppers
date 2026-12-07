package io.github.xandoid.javapeppers.aleppo.builder;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import javax.json.Json;
import javax.json.JsonBuilderFactory;
import javax.json.JsonObjectBuilder;
import java.util.ArrayList;
import java.util.StringTokenizer;

/**
 * Converts a RecordCapsule object into a String that is expressed as JSON.
 *
 * @author gfa
 */
public class JSONBuilder extends NullBuilder {

    public Object buildRecord(RecordCapsule r) {

        //System.out.println( r.toString());
        String bar = buildJSON(r);
        if (bar != null) {
            r.addDataCapsule(new DataCapsule(outputField, bar), false);
        }
        return r;
    }

    public Object buildHeader(RecordCapsule r) {
        // TODO Auto-generated method stub
        return "";
    }

    private String buildJSON(RecordCapsule rc) {
        String retval = null;
        JsonBuilderFactory factory = Json.createBuilderFactory(null);
        JsonObjectBuilder bldr = factory.createObjectBuilder();

        for (String foo : fieldList) {
            if (rc.checkField(foo)) {
                Object value = rc.getField(foo).getData();
                if (value == null) {
                    bldr.addNull(foo);
                } else {
                    bldr.add(foo, value.toString());
                }
            }
        }
        if (doTS) {
            bldr.add("timestamp", MiscUtil.getCurrentTimeString());
        }
        retval = bldr.build().toString();
        return retval;
    }

    @Override
    public boolean doInitialization() {
        // TODO Auto-generated method stub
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

        return true;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("JSONBuilder");
    private ArrayList<String> fieldList = new ArrayList<>();
    private String outputField = null;
    private boolean doTS = false;

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("fields", "the fields to include, separated by |"),
                optional("doTS", "true to add a timestamp member", "false").flag(),
                optional("outputField", "the field to put the JSON in"));
    }
}
