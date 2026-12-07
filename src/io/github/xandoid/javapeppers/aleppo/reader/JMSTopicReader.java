/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.reader;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQConnectionFactory;

import javax.jms.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * @author Gary Anderson
 */
public class JMSTopicReader extends SourceReader implements MessageListener {

    /*
     * (non-Javadoc)
     *
     * @see com.javapeppers.aleppo.reader.SourceReader#close()
     */
    @Override
    public boolean close() {
        try {
            if (session != null) {
                session.close();
            }
            if (c != null) {
                c.stop();
                c.close();
            }
        } catch (JMSException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }
        return true;
    }

    /*
     * (non-Javadoc)
     *
     * @see com.javapeppers.aleppo.reader.SourceReader#reset()
     */
    @Override
    public boolean reset() {
        close();
        initialized = doInitialization();
        return initialized;
    }

    /*
     * (non-Javadoc)
     *
     * @see com.javapeppers.aleppo.reader.SourceReader#read()
     */
    @Override
    public Object read() {
        // Blocks until a message is available. Messages are queued as they
        // arrive, so none are lost if several come in between reads.
        try {
            return messages.take();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /*
     * (non-Javadoc)
     *
     * @see com.javapeppers.aleppo.common.FlowNode#doInitialization()
     */
    @Override
    public boolean doInitialization() {
        boolean retval = false;
        String jms_url = ActiveMQConnection.DEFAULT_BROKER_URL;
        String jms_usr = ActiveMQConnection.DEFAULT_USER;
        String jms_pwd = ActiveMQConnection.DEFAULT_PASSWORD;
        String jms_topic = "topic";
        if (pmap.containsKey("jms.host") && pmap.containsKey("jms.port")) {
            jms_url = "tcp://" + pmap.get("jms.host") + ":" + pmap.get("jms.port");
        }
        ActiveMQConnectionFactory f = new ActiveMQConnectionFactory(jms_usr, jms_pwd, jms_url);

        try {
            c = f.createConnection();
            c.start();
            session = c.createSession(false, Session.AUTO_ACKNOWLEDGE);
            if (pmap.containsKey("jms.topic")) {
                jms_topic = (String) pmap.get("jms.topic");
            }
            dest = session.createTopic(jms_topic);
            consumer = session.createConsumer(dest);
            consumer.setMessageListener(this);
            retval = true;
        } catch (JMSException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }
        return retval;
    }

    private Destination dest = null;
    private Connection c = null;
    private Session session = null;
    private MessageConsumer consumer = null;

    private boolean initialized = false;
    private final BlockingQueue<String> messages = new LinkedBlockingQueue<>();

    /* (non-Javadoc)
     * @see javax.jms.MessageListener#onMessage(javax.jms.Message)
     */
    public void onMessage(Message arg0) {
        if (arg0 instanceof TextMessage) {
            TextMessage msg = (TextMessage) arg0;
            try {
                messages.add(msg.getText());
            } catch (JMSException e) {
                // TODO Auto-generated catch block
                e.printStackTrace();
            }
        } else {
            System.out.println(arg0.toString());
        }
    }

    /** The settings this reader reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("jms.host", "the JMS broker's host"),
                optional("jms.port", "the JMS broker's port").count(),
                optional("jms.topic", "the topic to read"));
    }
}
