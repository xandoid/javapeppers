package com.codeondemand.javapeppers.aleppo.reader;

import com.codeondemand.javapeppers.aleppo.testsupport.EmbeddedBroker;
import com.codeondemand.javapeppers.aleppo.writer.JMSTopicWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.ServerSocket;
import java.util.List;
import java.util.TreeMap;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JMSTopicWriter publishes each record's text to a JMS topic, and
 * JMSTopicReader returns the text of each message it receives, against an
 * embedded ActiveMQ broker. read() blocks until a message arrives, so every
 * test has a timeout.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class JmsTopicTest {

    private EmbeddedBroker broker;

    @BeforeEach
    void startBroker() throws Exception {
        broker = new EmbeddedBroker();
    }

    @AfterEach
    void stopBroker() throws Exception {
        broker.close();
    }

    private TreeMap<String, Object> connection(String topic) throws Exception {
        return params("jms.host", "localhost", "jms.port", broker.jmsPort(), "jms.topic", topic);
    }

    private JMSTopicReader subscribe(String topic) throws Exception {
        JMSTopicReader reader = new JMSTopicReader();
        assertTrue(reader.initialize(connection(topic)));
        return reader;
    }

    private JMSTopicWriter publisher(String topic) throws Exception {
        JMSTopicWriter writer = new JMSTopicWriter();
        writer.setPmap(connection(topic));
        return writer;
    }

    @Test
    void aPublishedMessageIsReadAsText() throws Exception {
        JMSTopicReader reader = subscribe("orders");
        JMSTopicWriter writer = publisher("orders");

        assertTrue(writer.write("hello"));

        assertEquals("hello", reader.read());
        writer.close();
        reader.close();
    }

    @Test
    void theReaderOnlyHearsItsOwnTopic() throws Exception {
        JMSTopicReader reader = subscribe("orders");
        JMSTopicWriter other = publisher("other");
        JMSTopicWriter orders = publisher("orders");

        other.write("not for us");
        orders.write("for us");

        assertEquals("for us", reader.read());
        other.close();
        orders.close();
        reader.close();
    }

    @Test
    void writeFailsWhenTheBrokerCantBeReached() throws Exception {
        int closedPort;
        try (ServerSocket s = new ServerSocket(0)) {
            closedPort = s.getLocalPort();
        }
        JMSTopicWriter writer = new JMSTopicWriter();
        writer.setPmap(params("jms.host", "localhost", "jms.port", String.valueOf(closedPort)));

        assertFalse(writer.write("hello"));
    }

    @Disabled("Bug: JMSTopicReader keeps only the latest message. Messages that arrive "
            + "before read() takes the previous one overwrite it and are lost, and read() "
            + "then waits for one that already came.")
    @Test
    void messagesThatArriveTogetherAreAllRead() throws Exception {
        JMSTopicReader reader = subscribe("orders");
        JMSTopicWriter writer = publisher("orders");

        writer.write("a");
        writer.write("b");
        writer.write("c");
        Thread.sleep(500); // let all three arrive before reading

        assertEquals(List.of("a", "b", "c"), List.of(reader.read(), reader.read(), reader.read()));
        writer.close();
        reader.close();
    }

    @Disabled("Bug: JMSTopicWriter.write() catches a failed send and still returns true, "
            + "so a record that never reached the broker is counted as delivered.")
    @Test
    void aFailedSendIsReportedAsAFailure() throws Exception {
        JMSTopicWriter writer = publisher("orders");
        assertTrue(writer.write("first"));

        broker.close();

        assertFalse(writer.write("second"));
    }
}
