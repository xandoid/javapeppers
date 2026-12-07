package io.github.xandoid.javapeppers.aleppo.reader;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;
import org.eclipse.paho.client.mqttv3.*;

import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * This class reads from an MQTT type broker and passes the message in a
 * DataCapsule named 'data' (this should be parameterized).
 *
 * @author gfa
 */
public class MqttReader extends SourceReader implements MqttCallback {

    @Override
    public boolean close() {
        // TODO Auto-generated method stub
        try {
            if (mqtt_sub != null) {
                mqtt_sub.disconnect();
            }
        } catch (MqttException e) {
            logger.error(e.toString());
        }
        return false;
    }

    @Override
    public boolean reset() {
        // TODO Auto-generated method stub
        return true;
    }

    @Override
    public Object read() {
        //myThread = Thread.currentThread();
        while (input.isEmpty()) {
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                // TODO Auto-generated catch block
                e.printStackTrace();
            }
            //Thread.yield();
        }
        return input.poll();
    }

    @Override
    public boolean doInitialization() {
        boolean retval = false;

        MqttConnectOptions opts = new MqttConnectOptions();
        opts.setCleanSession(true);

        String[] topics = new String[1];
        String client = null;
        topics[0] = "test";
        String mqtt_host = "localhost";
        int mqtt_port = 1883;
        bqos = new byte[1];
        bqos[0] = (byte) 0;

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

        opts.setCleanSession(true);
        if (pmap.containsKey("clean")) {
            boolean clean = Boolean.parseBoolean((String) pmap.get("clean"));
            opts.setCleanSession(clean);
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
        if (client == null) {
            // Paho rejects a null client id; make one up when none is configured.
            client = MqttClient.generateClientId();
        }
        if (pmap.containsKey("mqtt.uid")) {
            uid = (String) pmap.get("mqtt.uid");
            opts.setUserName(uid);
        }
        if (pmap.containsKey("mqtt.pwd")) {
            pwd = SecretResolver.password(pmap, "mqtt.pwd", pmap.containsKey("mqtt.pwd_encrypted"));
            opts.setPassword(pwd.toCharArray());
        }
        String cstring = "tcp://" + mqtt_host + ":" + mqtt_port;
        try {
            mqtt_sub = new MqttClient(cstring, client);

            mqtt_sub.setCallback(this);
            mqtt_sub.connect(opts);
            //mqtt_sub.subscribe(topics);
            subscribe(topics[0], bqos[0]);

            retval = true;
        } catch (MqttException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }

        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("MqttReader");

    // ***********************************************************************
    // Public methods and data
    // ***********************************************************************

    /**
     * Requests a subscription to the message broker . You must have passed a
     * MqttClient object in one of the constructors for this to work.
     *
     * @param topic The topic that should be subscribed.
     * @param qos   The quality of service for the subscription (0,1,2)
     */
    protected void subscribe(String topic, byte qos) {

        try {
            String[] theseTopics = new String[1];
            byte[] theseQoS = new byte[1];

            theseTopics[0] = topic;
            theseQoS[0] = qos;
            mqtt_sub.subscribe(theseTopics);

        } catch (MqttException ex) {
            ex.printStackTrace();
            logger.error(ex.toString());
        }
    }

    /**
     * Requests a subscription be terminated.
     *
     * @param topic The topic that should be unsubscribed.
     */
    public void unsubscibe(String topic) {

        try {
            String[] theseTopics = new String[1];

            theseTopics[0] = topic;
            mqtt_sub.unsubscribe(theseTopics);

        } catch (MqttException ex) {
            ex.printStackTrace();
            logger.error(ex.toString());
        }
    }

    // ***********************************************************************
    // Protected methods and data
    // ***********************************************************************

    protected byte[] bqos = null;
    /**
     * The MqttClient object that is connected to the broker.
     */
    protected MqttClient mqtt_sub = null;
    protected Object message = null;
    //protected Thread myThread = null;
    protected boolean suspended = false;
    protected int maxQueueBuffer = 10000;
    protected int minQueueBuffer = 500;
    protected String uid = "";
    protected String pwd = "";
    protected ConcurrentLinkedQueue<String> input = new ConcurrentLinkedQueue<>();

    public void connectionLost(Throwable arg0) {
        System.err.println("Connection lost.");
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken arg0) {
        // TODO Auto-generated method stub

    }

    @Override
    public void messageArrived(String topic, MqttMessage m) throws Exception {
        byte[] msg = m.getPayload();
        String message = new String(msg);
        logger.debug(message);
        if (input.size() < maxQueueBuffer) {
            if (m != null) {
                input.add(new String(m.getPayload()));
            }
        } else {
            //while( input.size() > minQueueBuffer){
            //	Thread.yield();
            //}
            System.err.println("Max queue exceeded.");
        }
    }

    /** The settings this reader reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("mqtt.host", "the MQTT broker's host"),
                optional("mqtt.port", "the MQTT broker's port").count(),
                optional("mqtt.topic", "the topic to subscribe to"),
                optional("mqtt.qos", "the MQTT quality of service").oneOf("0", "1", "2"),
                optional("mqtt.client", "the client id; one is generated if left out"),
                optional("mqtt.uid", "the user for the broker"),
                optional("mqtt.pwd", "the password for the broker").secret(),
                optional("mqtt.pwd_encrypted", "present if mqtt.pwd is base64-encoded the old way"),
                optional("clean", "true to start a clean session").flag());
    }
}
