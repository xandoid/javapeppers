package com.codeondemand.javapeppers.aleppo.reader;

import com.codeondemand.javapeppers.aleppo.testsupport.EmbeddedBroker;
import com.codeondemand.javapeppers.aleppo.writer.MqttMuxWriter;
import com.codeondemand.javapeppers.aleppo.writer.MqttWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.TreeMap;
import java.util.UUID;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MqttWriter and MqttMuxWriter publish to MQTT topics; MqttReader and
 * MqttTopicMonitor return the messages they receive. Runs against an embedded
 * ActiveMQ broker's MQTT connector. read() blocks until a message arrives, so
 * every test has a timeout.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class MqttTest {

    private EmbeddedBroker broker;

    @BeforeEach
    void startBroker() throws Exception {
        broker = new EmbeddedBroker();
    }

    @AfterEach
    void stopBroker() throws Exception {
        broker.close();
    }

    /** Connection parameters with a unique client id, plus extra key/value pairs. */
    private TreeMap<String, Object> mqtt(String... extra) throws Exception {
        TreeMap<String, Object> p = params("mqtt.host", "localhost", "mqtt.port", broker.mqttPort(),
                "mqtt.client", "c-" + UUID.randomUUID());
        p.putAll(params(extra));
        return p;
    }

    private <R extends MqttReader> R subscribe(R reader, String... params) throws Exception {
        assertTrue(reader.initialize(mqtt(params)));
        return reader;
    }

    private MqttWriter publisher(String... params) throws Exception {
        MqttWriter writer = new MqttWriter();
        writer.setPmap(mqtt(params));
        return writer;
    }

    // ---- MqttWriter -> MqttReader -----------------------------------------------

    @Test
    void aPublishedStringIsRead() throws Exception {
        MqttReader reader = subscribe(new MqttReader(), "mqtt.topic", "t");
        MqttWriter writer = publisher("mqtt.topic", "t");

        assertTrue(writer.write("hello"));

        assertEquals("hello", reader.read());
        writer.close();
        reader.close();
    }

    @Test
    void messagesAreReadInOrder() throws Exception {
        MqttReader reader = subscribe(new MqttReader(), "mqtt.topic", "t");
        MqttWriter writer = publisher("mqtt.topic", "t");

        writer.write("a");
        writer.write("b");

        assertEquals("a", reader.read());
        assertEquals("b", reader.read());
        writer.close();
        reader.close();
    }

    @Test
    void aRecordIsPublishedAsPipeTerminatedValues() throws Exception {
        MqttReader reader = subscribe(new MqttReader(), "mqtt.topic", "t");
        MqttWriter writer = publisher("mqtt.topic", "t");

        writer.write(record("A", "x", "B", 1));

        assertEquals("x|1|", reader.read());
        writer.close();
        reader.close();
    }

    @Test
    void fieldPublishesJustThatField() throws Exception {
        MqttReader reader = subscribe(new MqttReader(), "mqtt.topic", "t");
        MqttWriter writer = publisher("mqtt.topic", "t", "field", "B");

        writer.write(record("A", "x", "B", "only this"));

        assertEquals("only this", reader.read());
        writer.close();
        reader.close();
    }

    @Test
    void topicFieldChoosesTheTopicPerRecord() throws Exception {
        MqttReader reader = subscribe(new MqttReader(), "mqtt.topic", "alerts");
        MqttWriter writer = publisher("mqtt.topic", "t", "topic.field", "DEST", "field", "MSG");

        writer.write(record("DEST", "alerts", "MSG", "fire"));

        assertEquals("fire", reader.read());
        writer.close();
        reader.close();
    }

    @Test
    void aSplitFieldIsAppendedToTheTopic() throws Exception {
        MqttReader reader = subscribe(new MqttReader(), "mqtt.topic", "t/2");
        MqttWriter writer = publisher("mqtt.topic", "t/", "field", "MSG");

        writer.write(record("MSG", "two", "split", "2"));

        assertEquals("two", reader.read());
        writer.close();
        reader.close();
    }

    @Test
    void activatePublishesTheInitMessage() throws Exception {
        MqttReader reader = subscribe(new MqttReader(), "mqtt.topic", "t");
        MqttWriter writer = publisher("mqtt.topic", "t", "initmsg", "starting");

        writer.activate();

        assertEquals("starting", reader.read());
        writer.close();
        reader.close();
    }

    @Test
    void writeFailsWhenTheBrokerCantBeReached() throws Exception {
        MqttWriter writer = publisher("mqtt.topic", "t");
        broker.close();

        assertFalse(writer.write("hello"));
    }

    @Disabled("Bug: without an mqtt.client parameter, MqttReader and MqttWriter pass a null "
            + "client id to Paho, which throws IllegalArgumentException out of "
            + "initialization instead of using a generated id.")
    @Test
    void aClientIdIsOptional() throws Exception {
        TreeMap<String, Object> noClient = mqtt("mqtt.topic", "t");
        noClient.remove("mqtt.client");
        MqttReader reader = new MqttReader();
        MqttWriter writer = new MqttWriter();
        writer.setPmap(noClient);

        assertDoesNotThrow(() -> reader.initialize(noClient));
        assertTrue(writer.write("hello"));
        assertEquals("hello", reader.read());
    }

    // ---- MqttTopicMonitor -------------------------------------------------------

    @Test
    void topicMonitorListensToSeveralTopicsAndPrefixesTheTopic() throws Exception {
        MqttTopicMonitor monitor = subscribe(new MqttTopicMonitor(), "mqtt.topic", "a|b");
        MqttWriter toA = publisher("mqtt.topic", "a");
        MqttWriter toB = publisher("mqtt.topic", "b");

        toA.write("one");
        assertEquals("a|one", monitor.read());
        toB.write("two");
        assertEquals("b|two", monitor.read());
        toA.close();
        toB.close();
        monitor.close();
    }

    @Test
    void topicMonitorCanOmitTheTopic() throws Exception {
        MqttTopicMonitor monitor = subscribe(new MqttTopicMonitor(), "mqtt.topic", "a", "omit_topic", "true");
        MqttWriter writer = publisher("mqtt.topic", "a");

        writer.write("one");

        assertEquals("one", monitor.read());
        writer.close();
        monitor.close();
    }

    // ---- MqttMuxWriter ----------------------------------------------------------

    /** MqttMuxWriter writes a log.txt to the working directory; remove it if a test created it. */
    private static void withLogTxtCleanup(ThrowingRunnable test) throws Exception {
        Path log = Path.of("log.txt");
        boolean existed = Files.exists(log);
        try {
            test.run();
        } finally {
            if (!existed) {
                Files.deleteIfExists(log);
            }
        }
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private MqttMuxWriter mux(String... topicsByKey) throws Exception {
        TreeMap<String, Object> p = params("host.count", String.valueOf(topicsByKey.length / 2));
        for (int i = 0; i < topicsByKey.length; i += 2) {
            // key|client|host|port|topic|qos|uid|pwd
            p.put("mqtt.spec." + (i / 2), String.join("|", topicsByKey[i], "mux-" + UUID.randomUUID(),
                    "localhost", broker.mqttPort(), topicsByKey[i + 1], "0", "user", "pass"));
        }
        MqttMuxWriter writer = new MqttMuxWriter();
        writer.setPmap(p);
        return writer;
    }

    @Test
    void muxWriterSendsEachRecordToThePublisherNamedByItsSplitField() throws Exception {
        withLogTxtCleanup(() -> {
            MqttReader east = subscribe(new MqttReader(), "mqtt.topic", "east");
            MqttMuxWriter writer = mux("e", "east", "w", "west");

            assertTrue(writer.write(record("MSG", "hello east", "mqtt.split", "e")));

            assertEquals("hello east|", east.read());
            writer.close();
            east.close();
        });
    }

    @Test
    void muxWriterRejectsARecordForAnUnknownPublisher() throws Exception {
        withLogTxtCleanup(() -> {
            MqttMuxWriter writer = mux("e", "east");

            assertFalse(writer.write(record("MSG", "nowhere", "mqtt.split", "x")));
            writer.close();
        });
    }

    @Disabled("Bug: MqttMuxWriter writes every payload to a debug file, log.txt, in the "
            + "current working directory.")
    @Test
    void muxWriterLeavesNoLogFileBehind() throws Exception {
        Path log = Path.of("log.txt");
        Files.deleteIfExists(log);
        withLogTxtCleanup(() -> {
            MqttMuxWriter writer = mux("e", "east");
            writer.write(record("MSG", "hello", "mqtt.split", "e"));
            writer.close();

            assertFalse(Files.exists(log));
        });
    }
}
