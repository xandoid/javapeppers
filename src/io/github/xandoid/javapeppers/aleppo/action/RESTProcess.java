package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.AleppoMessages;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import org.apache.commons.codec.binary.Base64;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLConnection;

/**
 * The RESTProcess component calls a URL whose endpoint is expected to be a REST
 * service that returns some information. The response is placed in a
 * DataCapsule named REST_RESPONSE. The url setting gives the URL.
 * <p>
 * If parts of the URL (including the payload) must come from the record, write
 * them as the name of a field enclosed in '%' characters. For instance, %CITY%
 * is replaced with the value of the field named CITY.
 * <p>
 * Note: spaces that values put into the URL are replaced by '+' characters
 * before the URL is called.
 *
 * @author gfa
 */
public class RESTProcess extends RecordProcessor {

    public boolean doInitialization(RecordCapsule input) {
        boolean retval = false;

        if (pmap.containsKey(URL_STRING) && pmap.get(URL_STRING) instanceof String) {
            urlstring = (String) pmap.get(URL_STRING);
            retval = true;
        } else {
            logger.error(AleppoMessages.getString("RESTProcess.0"));
        }
        if (pmap.containsKey("username")) {
            username = (String) pmap.get("username");
        }
        if (pmap.containsKey("password")) {
            password = (String) pmap.get("password");
        }
        return retval;
    }

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        if (!initialized) {
            initialized = doInitialization(input);
        }
        return processResponse(input, doRESTRequest(input));
    }

    protected URL createURL(RecordCapsule input) {
        URL retval = null;
        if (urlstring != null) {
            // Encode each substituted field value so characters such as
            // & = ? # { } " | in record data can't break or alter the URL.
            // URLEncoder turns spaces into "+", matching the old behavior.
            String temp = input.replaceTokens(urlstring,
                    v -> java.net.URLEncoder.encode(v, java.nio.charset.StandardCharsets.UTF_8));
            temp = temp.replaceAll("\\s+", "+");
            try {
                retval = new URI(temp).toURL();
            } catch (IOException | URISyntaxException | IllegalArgumentException e) {
                logger.error(e.toString());
            }
        }
        return retval;
    }

    protected String doRESTRequest(RecordCapsule input) {
        String retval = null;
        // Build the URL from this record so %field% tokens get its values.
        url = createURL(input);
        if (url == null) {
            logger.error(AleppoMessages.getString("RESTProcess.4"));
            return null;
        }
        try {
            urlconn = url.openConnection();
            String basicauth = "Basic " + new String(Base64.encodeBase64(new String(username + ":" + password).getBytes()));
            urlconn.setRequestProperty("Authorization", basicauth);
            try (BufferedReader in = new BufferedReader(new InputStreamReader(urlconn.getInputStream()))) {
                String str = null;
                StringBuilder result = new StringBuilder();
                while ((str = in.readLine()) != null) {
                    result.append(str + " ");
                }
                retval = result.toString();
                in.close();
            }
        } catch (IOException e) {
            logger.error(e.toString());
        }

        return retval;
    }

    protected static RecordCapsule processResponse(RecordCapsule input, String response) {
        if (response != null && response.length() > 0) {
            input.addDataCapsule(new DataCapsule(REST_RESPONSE, response.toString()), false);
        } else {
            input.addDataCapsule(new DataCapsule(REST_RESPONSE, AleppoMessages.getString("RESTProcess.5")), false);
        }
        return input;
    }

    public final static String REST_RESPONSE = "REST_RESPONSE";
    public final static String URL_STRING = "url";
    protected String username = null;
    protected String password = null;
    protected URL url = null;
    protected boolean initialized = false;

    protected String urlstring = null;
    protected URLConnection urlconn = null;

    private static final Logger logger = LogManager.getLogger(RESTProcess.class);

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("url", "the service's URL; %FIELD% is filled in from each record"),
                optional("username", "the user for Basic authentication"),
                optional("password", "the password for Basic authentication").secret());
    }
}
