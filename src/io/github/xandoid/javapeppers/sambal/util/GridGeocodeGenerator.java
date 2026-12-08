package io.github.xandoid.javapeppers.sambal.util;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import org.apache.logging.log4j.LogManager;

import java.util.Random;
import java.util.TreeMap;

/**
 * Adds a random location to each record: a latitude and longitude field
 * (lat_tag and long_tag), inside the bounds given by min_lat, max_lat, min_long
 * and max_long.
 */
public class GridGeocodeGenerator extends RecordProcessor {

    @SuppressWarnings("unchecked")
    public boolean initialize(Object[] params) {

        boolean retval = false;

        if (params != null && params.length > 0 && params[0] instanceof TreeMap) {
            TreeMap<String, String> map = (TreeMap<String, String>) params[0];

            if (map.containsKey("min_lat") && map.containsKey("max_lat") && map.containsKey("min_long") && map.containsKey("max_long") && map.containsKey("lat_incr") && map.containsKey("long_incr") && map.containsKey("lat_tag") && map.containsKey("long_tag")) {
                min_lat = Double.valueOf(map.get("min_lat"));
                max_lat = Double.valueOf(map.get("max_lat"));
                min_long = Double.valueOf(map.get("min_long"));
                max_long = Double.valueOf(map.get("max_long"));
                lat_tag = map.get("lat_tag");
                long_tag = map.get("long_tag");
                lat_range = (int) (100000 * (max_lat - min_lat));
                long_range = (int) (100000 * (max_long - min_long));
                retval = true;
            }

        }

        // Remember it, so processRecord() doesn't initialize again.
        initialized = retval;
        return retval;
    }

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {

        if (!initialized) {
            // initialize(pmap) resolved to FlowNode.initialize(TreeMap), whose
            // doInitialization() used to return false, so this never worked.
            initialized = doInitialization();
        }

        if (initialized) {

            double templat = (lat_range > 0 ? rangen.nextInt(lat_range) : 0) / 100000.0;
            double templong = (long_range > 0 ? rangen.nextInt(long_range) : 0) / 100000.0;
            DataCapsule dclat = new DataCapsule(lat_tag, min_lat + templat);
            dclat.setMetaData("typeName", "REAL");
            dclat.setMetaData("type", java.sql.Types.REAL);
            dclat.setMetaData("length", 10);
            DataCapsule dclong = new DataCapsule(long_tag, min_long + templong);
            dclong.setMetaData("typeName", "REAL");
            dclong.setMetaData("type", java.sql.Types.REAL);
            dclong.setMetaData("length", 10);

            logger.debug("added " + lat_tag + " with value:" + templong);
            logger.debug("added " + long_tag + " with value:" + templat);

            input.addDataCapsule(dclat, false);
            input.addDataCapsule(dclong, false);
        }

        return input;
    }

    private double min_long = 0.0;
    private double max_long = 0.0;
    private double min_lat = 0.0;
    private double max_lat = 0.0;
    private Random rangen = new Random();
    private int lat_range = 0;
    private int long_range = 0;
    private String lat_tag = null;
    private String long_tag = null;
    private boolean initialized = false;

    /** Set up from the dataflow config's parameters (min_lat, max_lat, ...). */
    @Override
    public boolean doInitialization() {
        if (pmap == null) {
            return false;
        }
        TreeMap<String, String> map = new TreeMap<>();
        pmap.forEach((k, v) -> map.put(k, v == null ? null : v.toString()));
        return initialize(new Object[]{map});
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("GridGeocodeGenerator");

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("min_lat", "the grid's lowest latitude").number(),
                required("max_lat", "the grid's highest latitude").number(),
                required("min_long", "the grid's lowest longitude").number(),
                required("max_long", "the grid's highest longitude").number(),
                required("lat_incr", "the latitude step").number(),
                required("long_incr", "the longitude step").number(),
                required("lat_tag", "the name of the latitude field"),
                required("long_tag", "the name of the longitude field"));
    }
}
