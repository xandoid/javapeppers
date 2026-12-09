package io.github.xandoid.javapeppers.sambal.util;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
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
 * <p>
 * With lat_incr and long_incr, the locations are points of a grid: the minimum
 * plus a whole number of steps, up to the maximum. (They used to be required
 * but ignored.) Without them, any point within the bounds can be chosen, to
 * five decimal places.
 */
public class GridGeocodeGenerator extends RecordProcessor {

    @SuppressWarnings("unchecked")
    public boolean initialize(Object[] params) {

        boolean retval = false;

        if (params != null && params.length > 0 && params[0] instanceof TreeMap) {
            TreeMap<String, String> map = (TreeMap<String, String>) params[0];

            if (map.containsKey("min_lat") && map.containsKey("max_lat") && map.containsKey("min_long")
                    && map.containsKey("max_long") && map.containsKey("lat_tag") && map.containsKey("long_tag")) {
                min_lat = Double.parseDouble(map.get("min_lat").trim());
                max_lat = Double.parseDouble(map.get("max_lat").trim());
                min_long = Double.parseDouble(map.get("min_long").trim());
                max_long = Double.parseDouble(map.get("max_long").trim());
                lat_incr = step(map.get("lat_incr"));
                long_incr = step(map.get("long_incr"));
                lat_tag = map.get("lat_tag");
                long_tag = map.get("long_tag");
                retval = true;
            }

        }

        // Remember it, so processRecord() doesn't initialize again.
        initialized = retval;
        return retval;
    }

    /** A grid step from a setting, or 0 (no grid) if it is missing, blank or not positive. */
    private static double step(String value) {
        if (value == null || value.isBlank()) {
            return 0;
        }
        double d = Double.parseDouble(value.trim());
        return d > 0 ? d : 0;
    }

    /**
     * A random value from min up to max: a grid point (min plus a whole number
     * of steps, max included if it is one) when step is positive, otherwise
     * any value to five decimal places, max excluded.
     */
    private double pick(double min, double max, double step) {
        if (step > 0) {
            // The small allowance keeps max when rounding leaves it a hair short of a whole step.
            long steps = (long) Math.floor((max - min) / step + 1e-9);
            return min + (steps > 0 ? rangen.nextLong(steps + 1) : 0) * step;
        }
        int range = (int) (100000 * (max - min));
        return min + (range > 0 ? rangen.nextInt(range) : 0) / 100000.0;
    }

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {

        if (!initialized) {
            // initialize(pmap) resolved to FlowNode.initialize(TreeMap), whose
            // doInitialization() used to return false, so this never worked.
            initialized = doInitialization();
        }

        if (initialized) {

            double lat = pick(min_lat, max_lat, lat_incr);
            double lon = pick(min_long, max_long, long_incr);
            DataCapsule dclat = new DataCapsule(lat_tag, lat);
            dclat.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY, "REAL");
            dclat.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_SQL_TYPE_KEY, java.sql.Types.REAL);
            dclat.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY, 10);
            DataCapsule dclong = new DataCapsule(long_tag, lon);
            dclong.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY, "REAL");
            dclong.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_SQL_TYPE_KEY, java.sql.Types.REAL);
            dclong.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY, 10);

            // (These used to log each field with the other's offset.)
            logger.debug("added " + lat_tag + " with value:" + lat);
            logger.debug("added " + long_tag + " with value:" + lon);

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
    private double lat_incr = 0.0;
    private double long_incr = 0.0;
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
                optional("lat_incr", "the latitude step between grid points; without it, any latitude").number(),
                optional("long_incr", "the longitude step between grid points; without it, any longitude").number(),
                required("lat_tag", "the name of the latitude field"),
                required("long_tag", "the name of the longitude field"));
    }
}
