package io.github.xandoid.javapeppers.poblano.mqtt;

import io.github.xandoid.javapeppers.poblano.mqtt.base.MqttBrokerInfo;
import io.github.xandoid.javapeppers.poblano.mqtt.task.MqttTaskNode;
import org.eclipse.paho.client.mqttv3.MqttMessage;

/**
 * An MqttTaskNode for MqttTaskLauncherTest: it records how the launcher
 * configured it, and initialize() connects to nothing. The launcher creates
 * tasks by class name, so the most recent one is kept in {@link #last}.
 */
public class RecordingTask extends MqttTaskNode {

    public static volatile RecordingTask last;

    public String taskName;
    public MqttBrokerInfo pubBroker;
    public MqttBrokerInfo subBroker;
    public boolean initialized;

    @Override
    public void setTaskName(String name) {
        super.setTaskName(name);
        taskName = name;
    }

    @Override
    public void setPubBroker(MqttBrokerInfo broker) {
        super.setPubBroker(broker);
        pubBroker = broker;
    }

    @Override
    public void setSubBroker(MqttBrokerInfo broker) {
        super.setSubBroker(broker);
        subBroker = broker;
    }

    @Override
    public void initialize() {
        initialized = true;
        last = this;
    }

    public java.util.Hashtable<String, String> fields() {
        return fields;
    }

    @Override
    public void register() {
    }

    @Override
    public void messageArrived(String topic, MqttMessage msg) {
    }
}
