package io.github.xandoid.javapeppers.poblano.util;

import org.apache.commons.codec.binary.Base64;
import org.apache.logging.log4j.LogManager;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.TreeMap;

/**
 * Makes a request to a REST service over HTTP: GET by default or POST, with
 * request headers, Basic authentication and a payload.
 */
public class RESTConnection {

    public RESTConnection(String urlstring, String uid, String pwd) {
        this.username = uid;
        this.password = pwd;
        this.request_string = urlstring;
        intializeURL(urlstring);
    }

    private boolean intializeURL(String urlstring) {
        boolean retval = false;
        if (urlstring != null) {
            String temp = urlstring.replaceAll("\\s+", "+");
            try {
                url = new URI(temp).toURL();
                retval = true;
            } catch (IOException | URISyntaxException | IllegalArgumentException e) {
                logger.error(e.toString());
            }
        }
        return retval;
    }

    public void setPost() {
        this.isPost = true;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public void setProperty(String name, String value) {
        req_props.put(name, value);
    }

    /**
     * Opens the connection with the method, the request headers set with
     * setProperty() (on every request; they used to be sent only for POST),
     * Basic auth when a user is set (it used to send "null:null"), and for a
     * POST with a payload, the payload as the request body (it used to be
     * stored and never sent).
     */
    private HttpURLConnection open() throws IOException {
        HttpURLConnection urlconn = (HttpURLConnection) url.openConnection();
        urlconn.setReadTimeout(30000);
        if (isPost) {
            urlconn.setRequestMethod("POST");
        }
        for (String key : req_props.keySet()) {
            urlconn.setRequestProperty(key, req_props.get(key));
        }
        if (username != null) {
            String basicauth = "Basic " + new String(Base64.encodeBase64((username + ":" + password).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            urlconn.setRequestProperty("Authorization", basicauth);
        }
        if (isPost && payload != null) {
            urlconn.setDoOutput(true);
            try (OutputStream out = urlconn.getOutputStream()) {
                out.write(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
        }
        return urlconn;
    }

    /**
     * Makes the request and returns the response's lines joined by spaces,
     * or null if the request fails. Reads until the response ends (it used to
     * stop as soon as no bytes happened to be waiting, losing late bodies).
     */
    public String doRESTRequest() {
        String retval = null;
        HttpURLConnection urlconn = null;
        try {
            urlconn = open();
            try (BufferedReader in = new BufferedReader(new InputStreamReader(urlconn.getInputStream()))) {
                StringBuilder result = new StringBuilder();
                String str;
                while ((str = in.readLine()) != null) {
                    result.append(str).append(' ');
                }
                retval = result.toString();
            }
        } catch (IOException e) {
            logger.error(e.toString());
        } finally {
            if (urlconn != null) {
                urlconn.disconnect();
            }
        }
        return retval;
    }

    /**
     * Makes the request and returns the whole response body as is; for an
     * error status, the error body (empty if there is none). Null if the
     * request fails.
     */
    public String doRESTRequestBig() {
        String retval = null;
        HttpURLConnection urlconn = null;
        try {
            urlconn = open();
            int resp_code = urlconn.getResponseCode();
            InputStream istream = (200 <= resp_code && resp_code <= 299) ? urlconn.getInputStream() : urlconn.getErrorStream();
            if (istream == null) {
                retval = "";
            } else {
                try (InputStream in = istream) {
                    retval = new String(in.readAllBytes());
                }
            }
        } catch (IOException e) {
            logger.error(e.toString() + "|" + request_string);
        } finally {
            if (urlconn != null) {
                urlconn.disconnect();
            }
        }
        return retval;
    }

    private String username = null;
    private String password = null;
    private URL url = null;
    private boolean isPost = false;
    private String payload = null;
    private String request_string = null;
    private TreeMap<String, String> req_props = new TreeMap<>();
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("RESTConnection");

}
