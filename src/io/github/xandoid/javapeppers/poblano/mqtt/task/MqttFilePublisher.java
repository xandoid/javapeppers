package io.github.xandoid.javapeppers.poblano.mqtt.task;

import io.github.xandoid.javapeppers.poblano.mqtt.base.MqttPublisherThread;
import org.apache.logging.log4j.LogManager;
import org.eclipse.paho.client.mqttv3.MqttMessage;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;

/**
 * An MQTT task that publishes each line of a file (its file setting) to its
 * publish topic.
 */
public class MqttFilePublisher extends MqttTaskNode {

    public MqttFilePublisher() {
    }

    public MqttFilePublisher(String name) {
        super(name);
    }

    public void initialize() {
        super.initialize();
        if (fields.get("file") != null) {
            publishFile(fields.get("file"));
        }
    }

    @Override
    public void register() {
        // A publish-only task has no subscribe connection.
        if (this.mqtt_sub != null) {
            this.mqtt_sub.setCallback(this);
        }
    }

    private void publishFile(String file) {
        MqttPublisherThread pt = null;

        try {
            File ifile = new File(file);
            BufferedReader rdr = new BufferedReader(new FileReader(ifile));
            if (rdr.ready()) {
                pt = new MqttPublisherThread(getPub_client(), getPub_topic(), rdr.readLine(), getQos());
                if (pt != null) {
                    // Start the publisher (this was commented out, so nothing
                    // was ever published) and wait for it to send everything
                    // before disconnecting, so the two don't race.
                    Thread publisher = new Thread(pt);
                    publisher.start();
                    while (rdr.ready()) {
                        pt.setMsg(rdr.readLine());
                    }
                    pt.setMsg("EOF");
                    pt.setFinished();
                    publisher.join();
                }
                disconnect();
                rdr.close();
            }
        } catch (Exception e) {
            logger.error(e.toString());
        }

    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("MqttFilePublisher");

    @Override
    public void messageArrived(String topic, MqttMessage msg) {

    }
}
