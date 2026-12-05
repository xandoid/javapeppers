// --------------------------------------------------------------------------
//  javapeppers Confidential
//  
// --------------------------------------------------------------------------

package com.codeondemand.javapeppers.poblano.mqtt.base;

import org.apache.logging.log4j.LogManager;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;

import java.util.Hashtable;

/**
 * This manages connections to multiple brokers for an MQTT based component or
 * application.
 *
 * @author gfa
 */
public class MqttConnector {

    // ***********************************************************************
    // Constructors
    // ***********************************************************************

    /**
     * Constructor for MqttConnection
     */
    public MqttConnector() {
    }

    // ***********************************************************************
    // Public methods and data
    // ***********************************************************************

    /**
     * This initialization function provides the functionality to control all
     * the aspects of the connection including the retry interval and whether or
     * not a clean start is made for this connection.
     */
    public MqttClient addConnection(String name, String client, MqttBrokerInfo broker, boolean cleanstart) {
        this.cleanStart = cleanstart;
        return addConnection(name, client, broker);

    }

    /**
     * Connects to the MQTT based using a TCP type of connection.
     *
     * @param name   The name for the connection.
     * @param client A unique string to use when connection to the broker.
     * @param broker The MqttBrokerInfo object
     * @return An MqttClient object with a connection to the broker.
     */
    public MqttClient addConnection(String name, String client, MqttBrokerInfo broker) {

        mqtt = null;
        if (broker != null) {
            logger.debug("Adding connection: " + name + ":" + client + ":" + broker.getName());
            String key = name + "_" + broker.getName();

            if (connections.get(key) != null) {
                logger.debug("Connection already exists");
                return connections.get(key);
            }

            String connStr = "tcp://" + broker.getIp() + ":" + broker.getPort();
            logger.debug(connStr);

            try {
                MqttConnectOptions opts = new MqttConnectOptions();
                opts.setCleanSession(cleanStart);
                // Log in with the broker's credentials when it has them (they
                // used to be ignored).
                if (broker.getUid() != null) {
                    opts.setUserName(broker.getUid());
                }
                if (broker.getPwd() != null) {
                    opts.setPassword(broker.getPwd().toCharArray());
                }
                mqtt = new MqttClient(connStr, client);
                mqtt.connect(opts);

                connections.put(key, mqtt);
                byName.put(name, key);
            } catch (Exception ex) {
                logger.error("MQTT connect failed for client: " + client);
                logger.error(ex.toString());
                // Return null rather than a client that isn't connected.
                mqtt = null;
            }
        }
        return mqtt;
    }

    /**
     * Retrieves the MqttClient associated with a specified named connection
     *
     * @param name The name of the connection that should be retrieved.
     * @return Returns null if there is no such named connnection
     */
    /**
     * The connection added under {@code name} (the most recent one if it was
     * added for several brokers). Connections are stored under name and broker,
     * which this used to ignore, so it never found one.
     */
    public MqttClient getConnection(String name) {
        String key = keyFor(name);
        return key != null ? connections.get(key) : null;
    }

    private String keyFor(String name) {
        if (connections.containsKey(name)) {
            return name;
        }
        return byName.get(name);
    }

    /**
     * A wrapper for the WMQTT disconnect method
     */
    public void deleteConnection(String name) {

        String key = keyFor(name);
        if (key != null && connections.get(key) != null) {
            try {
                connections.get(key).disconnect();
                connections.remove(key);
                byName.values().remove(key);
            } catch (Exception ex) {
                logger.error(ex.toString());
            }
        }
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("MqttConnector");

    // ***********************************************************************
    // Protected methods and data
    // ***********************************************************************

    // ***********************************************************************
    // Private data and methods
    // ***********************************************************************
    private Hashtable<String, MqttClient> connections = new Hashtable<>();
    /** Each name's most recent connection key (name + "_" + broker name). */
    private Hashtable<String, String> byName = new Hashtable<>();
    private MqttClient mqtt = null;
    private boolean cleanStart = true;

}
