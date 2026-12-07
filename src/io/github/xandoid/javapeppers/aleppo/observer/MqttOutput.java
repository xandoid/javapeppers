package io.github.xandoid.javapeppers.aleppo.observer;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;

import io.github.xandoid.javapeppers.aleppo.common.FlowNode;

/**
 * This class writes to an MQTT compliant broker. The broker infomation needs to
 * be set in the configuration file.
 *
 * @author gfa
 */
public class MqttOutput extends NullObserver {

    public boolean close() {
        boolean retval = false;
        // TODO Auto-generated method stub
        try {
            if (mqtt_pub != null) {
                mqtt_pub.disconnect();
                retval = true;
            }
        } catch (MqttException e) {
            logger.error(e.toString());
        }
        return retval;
    }

    public void activate() {
        if (!initialized) {
            initialized = doInitialization();
        }
        if (pmap.containsKey("initmsg")) {
            try {
                mqtt_pub.publish(topics[0], ((String) pmap.get("initmsg")).getBytes(), bqos[0], false);
            } catch (MqttException e) {
                // TODO Auto-generated catch block
                e.printStackTrace();
            }
        }
    }

    public void flowEvent(FlowNode source, Object data) {
        if (!initialized) {
            initialized = doInitialization();
        }

        // System.out.println(data.getClass().getCanonicalName());
        if (data instanceof String && data.toString().trim().length() > 0) {
            byte[] payload = null;
            try {
                payload = data.toString().getBytes();
                // System.out.println(new String(">>>> " + data.toString()));
                mqtt_pub.publish(topics[0], payload, bqos[0], false);
            } catch (MqttException ex) {
                // ex.printStackTrace();
                // Client may have become disconnected.
                logger.error("Trying to reconnect client");
                if (!mqtt_pub.isConnected()) {
                    initialized = doInitialization();
                    try {
                        mqtt_pub.publish(topics[0], payload, bqos[0], false);
                    } catch (MqttException e) {
                        // TODO Auto-generated catch block
                        logger.error(e.toString());
                    }
                }
            }
        } else {
            System.out.println(data.getClass());
            System.out.println(data.toString());
        }
    }

    public boolean doInitialization() {
        boolean retval = false;

        MqttConnectOptions opts = new MqttConnectOptions();
        opts.setCleanSession(true);

        String client = null;
        topics[0] = "test";
        String mqtt_host = "localhost";
        int mqtt_port = 1883;

        if (pmap.containsKey("mqtt.host")) {
            mqtt_host = pmap.get("mqtt.host").toString();
        }
        if (pmap.containsKey("mqtt.qos")) {
            String temp = pmap.get("mqtt.qos").toString().trim();
            if (temp.equals("1")) {
                bqos[0] = (byte) 1;
            }
            if (temp.equals("2")) {
                bqos[0] = (byte) 2;
            }
        }
        if (pmap.containsKey("mqtt.port")) {
            mqtt_port = Integer.parseInt((String) pmap.get("mqtt.port"));
        }
        if (pmap.containsKey("mqtt.topic")) {
            topics[0] = (String) pmap.get("mqtt.topic");
        }
        if (pmap.containsKey("mqtt.client")) {
            client = (String) pmap.get("mqtt.client");
        }
        if (pmap.containsKey("mqtt.uid")) {
            String uid = (String) pmap.get("mqtt.uid");
            opts.setUserName(uid);
        }
        if (pmap.containsKey("mqtt.pwd")) {
            String pwd = SecretResolver.password(pmap, "mqtt.pwd", pmap.containsKey("mqtt.pwd_encrypted"));
            opts.setPassword(pwd.toCharArray());
        }
        String cstring = "tcp://" + mqtt_host + ":" + mqtt_port;

        // System.out.println(client);
        try {
            mqtt_pub = new org.eclipse.paho.client.mqttv3.MqttClient(cstring, client);

            mqtt_pub.connect(opts);
            retval = true;

        } catch (MqttException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }

        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("MqttOutput");

    protected MqttClient mqtt_pub = null;
    protected byte[] bqos = new byte[1];
    protected String[] topics = new String[1];
    protected boolean initialized = false;

    /** The settings this observer reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("mqtt.host", "the MQTT broker's host"),
                optional("mqtt.port", "the MQTT broker's port").count(),
                optional("mqtt.topic", "the topic to publish events to"),
                optional("mqtt.qos", "the MQTT quality of service").oneOf("0", "1", "2"),
                optional("mqtt.client", "the client id; one is generated if left out"),
                optional("mqtt.uid", "the user for the broker"),
                optional("mqtt.pwd", "the password for the broker").secret(),
                optional("mqtt.pwd_encrypted", "present if mqtt.pwd is base64-encoded the old way"),
                optional("initmsg", "a message to publish when the observer starts"));
    }
}
