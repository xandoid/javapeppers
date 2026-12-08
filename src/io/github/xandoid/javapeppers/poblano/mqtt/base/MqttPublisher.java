// --------------------------------------------------------------------------
//  
// --------------------------------------------------------------------------
package io.github.xandoid.javapeppers.poblano.mqtt.base;


import org.apache.logging.log4j.LogManager;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;

/**
 * This is a simple publishing class for sending messages to the MQTT broker.
 *
 * @author gfa
 */
public class MqttPublisher {

    // ***********************************************************************
    // Constructors
    // ***********************************************************************

    /**
     * Constructor for MqttPublisher
     */
    public MqttPublisher() {
    }

    /**
     * Constructor for initializing the publisher.
     *
     * @param mqtt The MqttClient connected to the broker.
     */
    public MqttPublisher(MqttClient mqtt) {
        this.mqtt = mqtt;
    }

    // ***********************************************************************
    // Public methods and data
    // ***********************************************************************

    /**
     * Publishes a message to each topic.
     *
     * @param topics   The topics to publish on.
     * @param message  The data to be published
     * @param qos      The quality of service at which the publication should be
     *                 delivered.
     * @param retained Whether the publication is retained.
     * @throws Exception if it couldn't be published.
     */
    public void publish(String[] topics, String message, byte qos, boolean retained) throws Exception {
        try {
            if (message != null) {
                byte[] payload = message.toString().getBytes();
                mqtt.publish(topics[0], payload, qos, retained);
            }
        } catch (MqttException ex) {
            logger.error(ex.toString());
            throw ex;
        }
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("MqttPublisher");

    // ***********************************************************************
    // Protected methods and data
    // ***********************************************************************
    /**
     * The MqttClient
     */
    protected MqttClient mqtt = null;

    // ***********************************************************************
    // Private data and methods
    // ***********************************************************************

}
