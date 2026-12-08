package io.github.xandoid.javapeppers.aleppo.transform;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.sambal.util.UtilityGenerator;
import org.apache.logging.log4j.LogManager;

import java.util.*;

/**
 * Replaces a field's value with generated data of the kind the type setting
 * names (passport_number, national_id, token_sample, integer, timestamp, date
 * or ip_address), to anonymize records. The other settings shape the generated
 * values.
 */
public class SanitizeTransform extends RecordTransform {

    public boolean doInitialization() {
        boolean retval = false;

        if (pmap.containsKey(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FIELD)) {
            field = (String) pmap.get(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FIELD);
            retval = true;
        } else {
            retval = false;
            logger.error("Unable to initialize SanitizeTransform: Missing field parameter.");
        }

        if (pmap.containsKey(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_TYPE)) {
            // In any case, as the declared choices are checked.
            type = ((String) pmap.get(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_TYPE)).trim().toLowerCase(java.util.Locale.ROOT);
            retval = true;
        } else {
            logger.error("Unable to initialize SanitizeTransform: Missing field parameter.");
            retval = false;
        }

        return retval;
    }

    public RecordCapsule doTransform(RecordCapsule input) {

        DataCapsule dc = null;
        if ((dc = input.getField(field)) != null) {
            if (type.equals(UtilityGenerator.PASSPORT_NUMBER)) {
                setPassportNumberData(dc);
            } else if (type.equals(UtilityGenerator.TIMESTAMP)) {
                setTimestampData(dc);
            } else if (type.equals(UtilityGenerator.DATE)) {
                setDateData(dc);
            } else if (type.equals(UtilityGenerator.NATIONAL_ID)) {
                dc.setData(UtilityGenerator.generateNationalIdNumber((String) pmap.get("country")));
            } else if (type.equals(UtilityGenerator.TOKEN_SAMPLE)) {
                setTokenSampleData(dc);
            } else if (type.equals(UtilityGenerator.IP_ADDRESS)) {
                setIPAddressData(dc);
            } else if (type.equals(UtilityGenerator.INTEGER)) {
                setIntegerData(dc);
            }
        }
        return input;
    }

    private static void setPassportNumberData(DataCapsule dc) {
        dc.setData(UtilityGenerator.generatePassportNumber());
    }

    private void setTimestampData(DataCapsule dc) {
        GregorianCalendar min = new GregorianCalendar();
        min.clear();
        min.set(1900, Calendar.JANUARY, 0);
        GregorianCalendar max = new GregorianCalendar();
        max.clear();
        max.set(2020, Calendar.DECEMBER, 31);

        if (pmap.containsKey(UtilityGenerator.PARAM_MIN)) {          String tmin = pmap.get(UtilityGenerator.PARAM_MIN).toString();
            StringTokenizer stok = new StringTokenizer(tmin, "-");
            min.set(Integer.parseInt(stok.nextToken()), Integer.parseInt(stok.nextToken()) - 1, Integer.parseInt(stok.nextToken())); // yyyy-MM-dd; Calendar months start at 0
        }
        if (pmap.containsKey(UtilityGenerator.PARAM_MAX)) {
            String tmax = pmap.get(UtilityGenerator.PARAM_MAX).toString();
            StringTokenizer stok = new StringTokenizer(tmax, "-");
            max.set(Integer.parseInt(stok.nextToken()), Integer.parseInt(stok.nextToken()) - 1, Integer.parseInt(stok.nextToken())); // yyyy-MM-dd; Calendar months start at 0
        }
        dc.setData(UtilityGenerator.generateTimeStamp(min.getTimeInMillis(), max.getTimeInMillis()));

    }

    private void setDateData(DataCapsule dc) {
        GregorianCalendar min = new GregorianCalendar();
        min.clear();
        min.set(1900, Calendar.JANUARY, 0);
        GregorianCalendar max = new GregorianCalendar();
        max.clear();
        max.set(2020, Calendar.DECEMBER, 31);

        if (pmap.containsKey(UtilityGenerator.PARAM_MIN)) {
            String tmin = pmap.get(UtilityGenerator.PARAM_MIN).toString();
            StringTokenizer stok = new StringTokenizer(tmin, "-");
            min.set(Integer.parseInt(stok.nextToken()), Integer.parseInt(stok.nextToken()) - 1, Integer.parseInt(stok.nextToken())); // yyyy-MM-dd; Calendar months start at 0
        }
        if (pmap.containsKey(UtilityGenerator.PARAM_MAX)) {
            String tmax = pmap.get(UtilityGenerator.PARAM_MAX).toString();
            StringTokenizer stok = new StringTokenizer(tmax, "-");
            max.set(Integer.parseInt(stok.nextToken()), Integer.parseInt(stok.nextToken()) - 1, Integer.parseInt(stok.nextToken())); // yyyy-MM-dd; Calendar months start at 0
        }

        dc.setData(UtilityGenerator.generateDate(min.getTimeInMillis(), max.getTimeInMillis()));

    }

    private void setTokenSampleData(DataCapsule dc) {
        if (token_list == null && pmap.containsKey("values")) {
            token_list = new ArrayList<>();
            StringTokenizer stok = new StringTokenizer(pmap.get("values").toString(), "|");
            while (stok.hasMoreTokens()) {
                token_list.add(stok.nextToken());
            }
        }
        if (token_list != null && token_list.size() > 0) {
            dc.setData(token_list.get(rangen.nextInt(token_list.size())));
        }
    }

    private void setIPAddressData(DataCapsule dc) {
        dc.setData(UtilityGenerator.generateIP((String) pmap.get("ip1"), (String) pmap.get("ip2"), (String) pmap.get("ip3"), (String) pmap.get("ip4")));

    }

    private void setIntegerData(DataCapsule dc) {
        double min = 0.0;
        double max = 100.0;
        double stddev = 25.0;
        double mean = 50.0;
        if (pmap.containsKey("mean")) {
            mean = Double.parseDouble(pmap.get(UtilityGenerator.PARAM_MEAN).toString());
        }
        if (pmap.containsKey("min")) {
            min = Double.parseDouble(pmap.get(UtilityGenerator.PARAM_MIN).toString());
        }
        if (pmap.containsKey("max")) {
            max = Double.parseDouble(pmap.get(UtilityGenerator.PARAM_MAX).toString());
        }
        if (pmap.containsKey("stddev")) {
            stddev = Double.parseDouble(pmap.get(UtilityGenerator.PARAM_STDDEV).toString());
        }
        dc.setData(UtilityGenerator.generateRandomGaussianInteger(mean, stddev, false, 0, min, max));

    }

    private String field = null;
    private String type = null;
    private ArrayList<String> token_list = null;
    private Random rangen = new Random();

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("SanitizeTransform");

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("field", "the field to replace with generated data"),
                required("type", "the kind of data to generate").oneOf("passport_number", "national_id", "token_sample", "integer", "timestamp", "date", "ip_address"),
                optional("country", "the country for national id numbers"),
                optional("min", "the smallest value or date"),
                optional("max", "the largest value or date"),
                optional("mean", "the mean of generated numbers").number(),
                optional("stddev", "the standard deviation of generated numbers").number(),
                optional("values", "values to choose from, separated by |"),
                optional("ip1", "a fixed first part of IP addresses"),
                optional("ip2", "a fixed second part"),
                optional("ip3", "a fixed third part"),
                optional("ip4", "a fixed fourth part"));
    }
}
