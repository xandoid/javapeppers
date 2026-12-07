/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.writer;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.LogManager;

import java.util.Properties;

/**
 * The KafkaWriter class basically wraps a KafkaProducer class as a aleppo
 * writer component.
 *
 * @author gfa
 */
public class KafkaWriter extends DestinationWriter {

    public boolean close() {
        // Sends are asynchronous; flush and close so buffered records are
        // delivered before the flow ends.
        if (kprod != null) {
            kprod.flush();
            kprod.close();
            kprod = null;
        }
        initialized = false;
        return true;
    }

    public boolean reset() {
        return close();
    }

    public boolean write(Object record) {
        boolean retval = true;
        if (!initialized) {
            initialized = doInitialization();
            if (!initialized) {
                logger.error("KafkaWriter needs keyfield, msgfield, brokerlist and topic parameters");
                return false;
            }
        }
        if (record instanceof RecordCapsule) {
            RecordCapsule rc = (RecordCapsule) record;
            String key = null;
            String msg = null;
            if (rc.getField(keyfield) != null && !rc.getField(keyfield).isNull()) {
                key = rc.getField(keyfield).getData().toString();
            }
            if (rc.getField(msgfield) != null && !rc.getField(msgfield).isNull()) {
                msg = rc.getField(msgfield).getData().toString();
            }
            ProducerRecord<String, String> message = new ProducerRecord<>(topic, key, msg);

            logger.debug("Sending: " + message);
            kprod.send(message);
        } else {
            retval = false;
        }
        return retval;
    }

    public boolean doInitialization() {
        boolean retval = true;
        if (pmap.containsKey("keyfield")) {
            keyfield = (String) pmap.get("keyfield");
        } else {
            retval = false;
        }
        if (pmap.containsKey("msgfield")) {
            msgfield = (String) pmap.get("msgfield");
        } else {
            retval = false;
        }
        if (pmap.containsKey("brokerlist")) {
            brokerlist = (String) pmap.get("brokerlist");
        } else {
            retval = false;
        }
        if (pmap.containsKey("topic")) {
            topic = (String) pmap.get("topic");
        } else {
            retval = false;
        }

        if (retval) {
            Properties p = new Properties();
            p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokerlist);
            p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            kprod = createProducer(p);
        }
        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("KafkaWriter");

    /**
     * Creates the producer from the connection properties. Tests override
     * this to substitute Kafka's MockProducer.
     */
    protected Producer<String, String> createProducer(Properties p) {
        return new KafkaProducer<>(p);
    }

    protected Producer<String, String> kprod = null;
    protected boolean initialized = false;
    protected String keyfield = null;
    protected String msgfield = null;
    protected String brokerlist = null;
    protected String topic = null;

    @Override
    public void activate() {
        // TODO Auto-generated method stub

    }

    /** The settings this writer reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("brokerlist", "the Kafka brokers, as host:port,host:port"),
                required("topic", "the topic to send to"),
                required("keyfield", "the field whose value is each message's key"),
                required("msgfield", "the field whose value is each message"));
    }
}
