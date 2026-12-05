package com.codeondemand.javapeppers.aleppo.writer;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Properties;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * KafkaWriter sends each record as a message whose key and value come from
 * two of its fields. Tested with Kafka's MockProducer in place of a real
 * producer, so this covers the writer's own logic, not a live broker.
 */
class KafkaWriterTest {

    /** A KafkaWriter that uses a MockProducer and remembers the connection properties it was given. */
    static class MockedKafkaWriter extends KafkaWriter {
        final MockProducer<String, String> mock = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
        Properties producerProps;

        @Override
        protected Producer<String, String> createProducer(Properties p) {
            producerProps = p;
            return mock;
        }
    }

    private static MockedKafkaWriter writer() {
        MockedKafkaWriter w = new MockedKafkaWriter();
        w.setPmap(params("keyfield", "ID", "msgfield", "BODY", "brokerlist", "broker1:9092,broker2:9092", "topic", "events"));
        return w;
    }

    private static List<String> sent(MockedKafkaWriter w) {
        return w.mock.history().stream().map(r -> r.topic() + ":" + r.key() + ":" + r.value()).toList();
    }

    @Test
    void sendsEachRecordToTheTopicKeyedByTheKeyField() {
        MockedKafkaWriter w = writer();

        assertTrue(w.write(record("ID", 1, "BODY", "first")));
        assertTrue(w.write(record("ID", 2, "BODY", "second")));

        assertEquals(List.of("events:1:first", "events:2:second"), sent(w));
    }

    @Test
    void connectsToTheBrokerList() {
        MockedKafkaWriter w = writer();
        w.write(record("ID", 1, "BODY", "x"));

        assertEquals("broker1:9092,broker2:9092", w.producerProps.get("bootstrap.servers"));
    }

    @Test
    void aMissingKeyFieldSendsANullKey() {
        MockedKafkaWriter w = writer();

        w.write(record("BODY", "no key"));

        ProducerRecord<String, String> r = w.mock.history().get(0);
        assertNull(r.key());
        assertEquals("no key", r.value());
    }

    @Test
    void onlyRecordCapsulesAreSent() {
        MockedKafkaWriter w = writer();

        assertFalse(w.write("a string"));
        assertTrue(w.mock.history().isEmpty());
    }

    @Disabled("Bug: close() doesn't flush or close the producer. Kafka sends in the "
            + "background, so records still buffered when the flow ends can be lost.")
    @Test
    void closeFlushesAndClosesTheProducer() {
        MockedKafkaWriter w = writer();
        w.write(record("ID", 1, "BODY", "x"));

        w.close();

        assertTrue(w.mock.closed());
    }

    @Disabled("Bug: if keyfield, msgfield, brokerlist or topic is missing, no producer is "
            + "created and write() throws (building the message with no topic) instead of "
            + "returning false.")
    @Test
    void writeFailsWithoutThrowingWhenNotConfigured() {
        MockedKafkaWriter w = new MockedKafkaWriter();
        w.setPmap(params("keyfield", "ID", "msgfield", "BODY")); // no brokerlist or topic

        assertDoesNotThrow(() -> assertFalse(w.write(record("ID", 1, "BODY", "x"))));
    }
}
