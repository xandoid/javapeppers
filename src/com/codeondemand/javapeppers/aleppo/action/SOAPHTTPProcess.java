/**
 *
 */
package com.codeondemand.javapeppers.aleppo.action;

import com.codeondemand.javapeppers.aleppo.common.DataCapsule;
import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.aleppo.common.RecordProcessor;
import com.codeondemand.javapeppers.aleppo.reader.FileSourceReader;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;

public class SOAPHTTPProcess extends RecordProcessor {

    public boolean doInitialization() {
        boolean retval = false;
        StringBuilder sb = new StringBuilder();
        if (pmap.containsKey("file") && pmap.get("file") instanceof String) {
            String filename = (String) pmap.get("file");
            FileSourceReader rdr = new FileSourceReader();
            rdr.initialize(filename);
            String temp = null;
            while ((temp = (String) rdr.read()) != null) {
                sb.append(temp.trim() + " ");
            }
            rdr.close();
        } else {
            logger.error("No SOAP request template file provided");
        }

        if (pmap.containsKey("url")) {
            setUrl((String) pmap.get("url"));
        }

        if (pmap.containsKey("userid")) {
            setUserid((String) pmap.get("userid"));
        }

        if (pmap.containsKey("pwd")) {
            setPwd((String) pmap.get("pwd"));
        }

        setSoapRequest(sb.toString());

        String foo = System.getenv().get("TRUST_STORE");
        if (foo != null) {
            logger.debug("Setting trust store to :" + foo);
            System.setProperty("javax.net.ssl.trustStore", foo);
        } else {
            String path = System.getenv("PATH");
            String[] tokens = path.split(":");
            if (tokens.length == 0) {
                tokens = path.split(";");
            }
            for (String token : tokens) {
                if (token.contains("java") && token.contains("bin")) {
                    foo = tokens[1];
                }
            }
            if (foo == null) {
                logger.debug("Unable to locate java home directory. Please set JAVA_HOME" + " Environment variable.");
            } else {

                char temp = File.separatorChar;
                String bar = foo + temp + ".." + temp + "jre" + temp + "lib" + temp + "security" + temp + "cacerts";
                logger.debug("Setting TRUST_STORE to " + bar);
                System.setProperty("javax.net.ssl.trustStore", bar);
            }
        }
        logger.debug("Using java home as: " + foo);

        // SSLSocketFactory factory = (SSLSocketFactory) SSLSocketFactory
        // .getDefault();

        return retval;
    }

    private static RecordCapsule processResponse(RecordCapsule input, String response) {
        if (response.length() > 0) {
            input.addDataCapsule(new DataCapsule("SOAP_RESPONSE", response.toString()), false);
        } else {
            input.addDataCapsule(new DataCapsule("SOAP_RESPONSE", "No response"), false);
        }
        return input;
    }

    public RecordCapsule processRecord(RecordCapsule input) {
        RecordCapsule retval = input;
        String request = new String(soapRequest);
        if (input != null) {
            for (int i = 0; i < input.getFieldCount(); i++) {
                if (!input.getField(i).isNull()) {
                    String token = input.getField(i).getName();
                    String value = input.getField(i).getData().toString();
                    token = "%" + token + "%";
                    request = request.replace(token, value);
                }
            }
            request = request.replace("> ", ">");
            request = request.replace(" <", "<");

            URL u = null;
            try {
                u = new URI(url).toURL();
            } catch (MalformedURLException | URISyntaxException | IllegalArgumentException e) {
                logger.error(e.toString() + ":" + url);
            }
            logger.debug("URL Class:" + u);

            // HttpURLConnection covers both http:// and https:// URLs.
            HttpURLConnection c = null;
            StringBuilder outputsb = new StringBuilder();
            try {
                if (u != null) {
                    c = (HttpURLConnection) u.openConnection();
                }
                if (c != null) {
                    c.setRequestMethod("POST");

                    String userPass = userid + ":" + pwd;
                    if (userid != null) {
                        String base64UserPass = base64Encode(userPass.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                        c.addRequestProperty("Authorization", "Basic " + base64UserPass);
                    }
                    c.addRequestProperty("SOAPAction", "Send");
                    c.setAllowUserInteraction(true);
                    c.setDoInput(true);
                    c.setDoOutput(true);

                    c.connect();
                    PrintWriter pw = null;
                    pw = new PrintWriter(new OutputStreamWriter(c.getOutputStream()));
                    pw.println(request + "\r\n");
                    pw.flush();

                    logger.debug("SOAP Request (sent): " + request);

                    BufferedReader sw = new BufferedReader(new InputStreamReader(c.getInputStream()));
                    String line = null;
                    while ((line = sw.readLine()) != null) {
                        outputsb.append(line);
                    }
                    c.disconnect();
                    retval = processResponse(retval, outputsb.toString());
                }
            } catch (IOException e1) {
                logger.error(e1.toString());
            }

            logger.debug("SOAP Response: " + outputsb.toString());
        }
        return retval;
    }

    public void setUserid(String userid) {
        this.userid = userid;
        logger.debug("Userid: " + userid);
    }

    public void setPwd(String pwd) {
        this.pwd = pwd;
        logger.debug("Password: " + pwd);
    }

    public void setUrl(String url) {
        logger.debug("URL: " + url);
        this.url = url;
    }

    protected String soapRequest = null;

    public String getSoapRequest() {

        return soapRequest;
    }

    public void setSoapRequest(String soap_request) {
        logger.debug("SOAP Request (template): " + soap_request);
        this.soapRequest = soap_request;
    }

    /**
     * Standard base64, as HTTP Basic auth expects. (This used to be
     * MiscUtil.encodeB64String, which encodes twice and adds a line break that
     * isn't allowed in a header, so every request failed.)
     */
    private static String base64Encode(byte[] bytes) {
        return java.util.Base64.getEncoder().encodeToString(bytes);
    }

    protected String userid = null;
    protected String pwd = null;
    protected String url = null;

    // Class specific log4j logger

    // Class specific log4j logger
    private static final Logger logger = LogManager.getLogger(SOAPHTTPProcess.class);

    @Override
    public void done() {
        // TODO Auto-generated method stub

    }

}
