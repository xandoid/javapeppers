package io.github.xandoid.javapeppers.poblano.mqtt;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MqttTaskLauncher reads brokers and tasks from an XML config and starts each
 * task. RecordingTask stands in for a real task so the configuration it is
 * given can be checked without a broker.
 */
class MqttTaskLauncherTest {

    @TempDir
    Path dir;

    @BeforeEach
    void forgetLastTask() {
        RecordingTask.last = null;
    }

    private Path config(String taskAttributes) throws IOException {
        return Files.writeString(dir.resolve("tasks.xml"), """
                <config>
                  <brokers>
                    <broker name="main" ip="10.0.0.5" port="1883" uid="svc" pwd="s3cret"/>
                    <broker name="backup" ip="10.0.0.6" port="1884"/>
                  </brokers>
                  <tasks>
                    <task name="t1" classname="%s" %s>
                      <arg field="filename" value="/tmp/out.txt"/>
                      <arg field="mode" value="append"/>
                    </task>
                  </tasks>
                </config>
                """.formatted(RecordingTask.class.getName(), taskAttributes));
    }

    @Test
    void aTaskClassCanHaveItsPre20Name() throws IOException {
        String oldName = RecordingTask.class.getName().replace("io.github.xandoid.javapeppers.", "com.codeondemand.javapeppers.");
        Path cfg = config("pub_broker=\"main\" sub_broker=\"backup\"");
        Files.writeString(cfg, Files.readString(cfg).replace(RecordingTask.class.getName(), oldName));

        new MqttTaskLauncher().initialize(cfg.toString());

        assertTrue(RecordingTask.last != null && RecordingTask.last.initialized, "the task was not started");
    }

    @Test
    void startsEachTaskWithItsBrokersTopicsAndArguments() throws IOException {
        new MqttTaskLauncher().initialize(config(
                "pub_broker=\"main\" sub_broker=\"backup\" pub_topic=\"out\" sub_topic=\"in\"").toString());

        RecordingTask t = RecordingTask.last;
        assertTrue(t.initialized);
        assertEquals("t1", t.taskName);
        assertEquals("10.0.0.5", t.pubBroker.getIp());
        assertEquals("svc", t.pubBroker.getUid(), "broker credentials are read from the config");
        assertEquals("s3cret", t.pubBroker.getPwd());
        assertNull(t.subBroker.getUid(), "a broker without credentials has none");
        assertEquals("1884", t.subBroker.getPort());
        assertEquals("out", t.getPub_topic());
        assertEquals("in", t.getSub_topic());
        assertEquals(Map.of("filename", "/tmp/out.txt", "mode", "append"), Map.copyOf(t.fields()));
    }

    @Test
    void anUnknownTaskClassIsSkipped() throws IOException {
        Path cfg = Files.writeString(dir.resolve("tasks.xml"),
                "<config><tasks><task name=\"x\" classname=\"no.such.Task\"/></tasks></config>");

        assertDoesNotThrow(() -> new MqttTaskLauncher().initialize(cfg.toString()));
        assertNull(RecordingTask.last);
    }

    @Test
    void qosIsReadAsANumber() throws IOException {
        new MqttTaskLauncher().initialize(config("pub_broker=\"main\" sub_broker=\"main\" qos=\"1\"").toString());

        assertEquals(1, RecordingTask.last.getQos());
    }

    @Test
    void aTaskNeedsOnlyTheBrokersItUses() throws IOException {
        new MqttTaskLauncher().initialize(config("pub_broker=\"main\" pub_topic=\"out\"").toString());

        assertTrue(RecordingTask.last != null && RecordingTask.last.initialized, "the task was not started");
        assertNull(RecordingTask.last.subBroker);
    }
}
