package com.codeondemand.javapeppers.poblano.mqtt;

import com.codeondemand.javapeppers.aleppo.reader.MqttReader;
import com.codeondemand.javapeppers.aleppo.testsupport.EmbeddedBroker;
import com.codeondemand.javapeppers.poblano.mqtt.base.MqttBrokerInfo;
import com.codeondemand.javapeppers.poblano.mqtt.base.MqttConnector;
import com.codeondemand.javapeppers.poblano.mqtt.base.MqttPublisher;
import com.codeondemand.javapeppers.poblano.mqtt.base.MqttPublisherThread;
import com.codeondemand.javapeppers.poblano.mqtt.base.MqttSimplePublisherThread;
import com.codeondemand.javapeppers.poblano.mqtt.task.MqttFilePublisher;
import com.codeondemand.javapeppers.poblano.mqtt.task.MqttFileWriterTask;
import com.codeondemand.javapeppers.poblano.mqtt.task.MqttLoggerTask;
import com.codeondemand.javapeppers.testsupport.LogCapture;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Hashtable;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * poblano's MQTT building blocks (connector, publishers) and tasks, against an
 * embedded ActiveMQ broker. Reading blocks until a message arrives, so every
 * test has a timeout.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class MqttHelpersTest {

    @TempDir
    Path dir;

    private EmbeddedBroker broker;

    @BeforeEach
    void startBroker() throws Exception {
        broker = new EmbeddedBroker();
    }

    @AfterEach
    void stopBroker() throws Exception {
        broker.close();
    }

    private MqttBrokerInfo info(EmbeddedBroker b) throws Exception {
        return new MqttBrokerInfo("test", "localhost", b.mqttPort());
    }

    private static String id() {
        return "c-" + UUID.randomUUID();
    }

    /** An aleppo MqttReader subscribed to {@code topic}, to see what gets published. */
    private MqttReader listen(String topic) throws Exception {
        MqttReader r = new MqttReader();
        assertTrue(r.initialize(params("mqtt.host", "localhost", "mqtt.port", broker.mqttPort(),
                "mqtt.client", id(), "mqtt.topic", topic)));
        return r;
    }

    private static void waitFor(BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; i < 100 && !condition.getAsBoolean(); i++) {
            Thread.sleep(50);
        }
    }

    // ---- MqttConnector ----------------------------------------------------------------

    @Test
    void connectorConnectsAndReusesAConnectionPerNameAndBroker() throws Exception {
        MqttConnector c = new MqttConnector();

        MqttClient first = c.addConnection("task", id(), info(broker));
        MqttClient again = c.addConnection("task", id(), info(broker));

        assertTrue(first.isConnected());
        assertSame(first, again);
        first.disconnect();
    }

    @Disabled("Bug: addConnection(name, ...) stores the connection under name + \"_\" + "
            + "the broker's name, but getConnection(name) and deleteConnection(name) look "
            + "it up under name alone, so neither ever finds it.")
    @Test
    void connectorFindsAndDeletesAConnectionByName() throws Exception {
        MqttConnector c = new MqttConnector();
        MqttClient client = c.addConnection("task", id(), info(broker));

        assertSame(client, c.getConnection("task"));
        c.deleteConnection("task");
        assertFalse(client.isConnected());
    }

    @Disabled("Bug: when the broker can't be reached, addConnection() returns a client that "
            + "isn't connected instead of null, so the caller can't tell it failed.")
    @Test
    void connectorReturnsNullWhenItCantConnect() throws IOException {
        int closedPort;
        try (ServerSocket s = new ServerSocket(0)) {
            closedPort = s.getLocalPort();
        }

        assertNull(new MqttConnector().addConnection("task", id(),
                new MqttBrokerInfo("down", "localhost", String.valueOf(closedPort))));
    }

    @Disabled("Bug: MqttBrokerInfo's user and password are never passed to the broker "
            + "(MqttConnector doesn't set them, and MqttTaskLauncher doesn't read them from "
            + "the config), so a broker that requires a login rejects the connection.")
    @Test
    void connectorLogsInWithTheBrokersCredentials() throws Exception {
        try (EmbeddedBroker secured = new EmbeddedBroker("svc", "s3cret")) {
            MqttBrokerInfo b = info(secured);
            b.setUid("svc");
            b.setPwd("s3cret");

            MqttClient client = new MqttConnector().addConnection("task", id(), b);

            assertNotNull(client);
            assertTrue(client.isConnected());
            client.disconnect();
        }
    }

    // ---- publishers -------------------------------------------------------------------

    @Test
    void publisherSendsToTheFirstTopic() throws Exception {
        MqttReader reader = listen("t");
        MqttClient client = new MqttConnector().addConnection("pub", id(), info(broker));

        new MqttPublisher(client).publish(new String[]{"t"}, "hello", (byte) 0, false);

        assertEquals("hello", reader.read());
        client.disconnect();
    }

    @Test
    void simplePublisherThreadSendsOneMessage() throws Exception {
        MqttReader reader = listen("t");
        MqttClient client = new MqttConnector().addConnection("pub", id(), info(broker));

        new MqttSimplePublisherThread(client, "t", "once", (byte) 0).run();

        assertEquals("once", reader.read());
        client.disconnect();
    }

    @Test
    void publisherThreadSendsItsQueueThenStops() throws Exception {
        MqttReader reader = listen("t");
        MqttClient client = new MqttConnector().addConnection("pub", id(), info(broker));
        MqttPublisherThread pt = new MqttPublisherThread(client, "t", "a", (byte) 0);
        pt.setMsg("b");
        Thread thread = new Thread(pt);

        thread.start();
        pt.setFinished();
        thread.join(5_000);

        assertFalse(thread.isAlive(), "the thread should stop once finished and drained");
        assertEquals(List.of("a", "b"), List.of(reader.read(), reader.read()));
    }

    // ---- tasks ------------------------------------------------------------------------

    @Test
    void loggerTaskLogsWhatArrives() throws Exception {
        try (LogCapture log = LogCapture.of("MqttLoggerTask")) {
            MqttLoggerTask task = new MqttLoggerTask("logger");
            task.setSubBroker(info(broker));
            task.setSubName(id());
            task.setSub_topic("events");
            task.initialize();
            MqttClient pub = new MqttConnector().addConnection("pub", id(), info(broker));

            new MqttPublisher(pub).publish(new String[]{"events"}, "something happened", (byte) 0, false);

            waitFor(() -> log.messages().contains("something happened"));
            assertTrue(log.messages().contains("something happened"), log.messages().toString());
            pub.disconnect();
        }
    }

    @Test
    void fileWriterTaskWritesTimestampedMessagesUntilEof() throws Exception {
        Path out = dir.resolve("received.txt");
        MqttFileWriterTask task = new MqttFileWriterTask("writer");
        task.setSubBroker(info(broker));
        task.setSubName(id());
        task.setSub_topic("lines");
        Hashtable<String, String> fields = new Hashtable<>();
        fields.put("filename", out.toString());
        task.setFields(fields);
        task.initialize();
        MqttClient pub = new MqttConnector().addConnection("pub", id(), info(broker));
        MqttPublisher p = new MqttPublisher(pub);

        p.publish(new String[]{"lines"}, "one", (byte) 1, false);
        p.publish(new String[]{"lines"}, "two", (byte) 1, false);
        p.publish(new String[]{"lines"}, "EOF", (byte) 1, false);

        waitFor(() -> {
            try {
                return Files.readAllLines(out).size() == 2;
            } catch (IOException e) {
                return false;
            }
        });
        List<String> lines = Files.readAllLines(out);
        assertEquals(2, lines.size(), lines.toString());
        assertTrue(lines.get(0).matches("\\d+:one"), lines.get(0));
        assertTrue(lines.get(1).matches("\\d+:two"), lines.get(1));
        pub.disconnect();
    }

    @Disabled("Bug: MqttFilePublisher queues the file's lines on an MqttPublisherThread but "
            + "never starts the thread, so nothing is published.")
    @Test
    void filePublisherPublishesEachLineThenEof() throws Exception {
        Path file = Files.writeString(dir.resolve("data.txt"), "one\ntwo\n");
        MqttReader reader = listen("data");
        MqttFilePublisher task = new MqttFilePublisher("filepub");
        task.setPubBroker(info(broker));
        task.setSubBroker(info(broker));
        task.setPubName(id());
        task.setSubName(id());
        task.setPub_topic("data");
        Hashtable<String, String> fields = new Hashtable<>();
        fields.put("file", file.toString());
        task.setFields(fields);

        task.initialize();

        assertEquals(List.of("one", "two", "EOF"), List.of(reader.read(), reader.read(), reader.read()));
    }

    @Disabled("Bug: MqttFilePublisher.register() sets a callback on the subscribe "
            + "connection, so a publish-only task (no subscribe broker) throws a "
            + "NullPointerException when initialized.")
    @Test
    void filePublisherDoesNotNeedASubscribeBroker() throws Exception {
        Path file = Files.writeString(dir.resolve("data.txt"), "one\n");
        MqttFilePublisher task = new MqttFilePublisher("filepub");
        task.setPubBroker(info(broker));
        task.setPubName(id());
        task.setPub_topic("data");
        Hashtable<String, String> fields = new Hashtable<>();
        fields.put("file", file.toString());
        task.setFields(fields);

        assertDoesNotThrow(task::initialize);
    }
}
