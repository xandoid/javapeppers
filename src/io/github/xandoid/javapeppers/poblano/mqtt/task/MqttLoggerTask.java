package io.github.xandoid.javapeppers.poblano.mqtt.task;

import org.apache.logging.log4j.LogManager;
import org.eclipse.paho.client.mqttv3.MqttMessage;


/**
 * An MQTT task that logs each message it receives.
 */
public class MqttLoggerTask extends MqttTaskNode {

    public MqttLoggerTask() {
    }

    public MqttLoggerTask(String name) {
        super(name);
    }

    protected void processPayload(byte[] data) {
        logger.info(new String(data));
    }

    public void register() {
        this.mqtt_sub.setCallback(this);
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("MqttLoggerTask");

    @Override
    public void messageArrived(String topic, MqttMessage msg) {
        processPayload(msg.getPayload());
    }

}
