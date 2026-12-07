package io.github.xandoid.javapeppers.aleppo.testsupport;

import org.apache.activemq.broker.BrokerService;
import org.apache.activemq.broker.TransportConnector;

import java.net.URI;
import java.util.UUID;

/**
 * An in-memory ActiveMQ broker for one test, listening for JMS (OpenWire) and
 * MQTT on free local ports. Use with try-with-resources or stop it in @AfterEach.
 */
public final class EmbeddedBroker implements AutoCloseable {

    private final BrokerService broker = new BrokerService();
    private final TransportConnector jms;
    private final TransportConnector mqtt;

    public EmbeddedBroker() throws Exception {
        this(null, null);
    }

    /**
     * A broker that only accepts clients logging in as {@code user} with
     * {@code password} (or any client, if user is null).
     */
    public EmbeddedBroker(String user, String password) throws Exception {
        if (user != null) {
            broker.setPlugins(new org.apache.activemq.broker.BrokerPlugin[]{
                    new org.apache.activemq.security.SimpleAuthenticationPlugin(java.util.List.of(
                            new org.apache.activemq.security.AuthenticationUser(user, password, "users")))});
        }
        broker.setBrokerName("test-" + UUID.randomUUID());
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        jms = broker.addConnector("tcp://localhost:0");
        mqtt = broker.addConnector("mqtt://localhost:0");
        broker.start();
        broker.waitUntilStarted();
    }

    public String jmsPort() throws Exception {
        return String.valueOf(port(jms));
    }

    public String mqttPort() throws Exception {
        return String.valueOf(port(mqtt));
    }

    private static int port(TransportConnector connector) throws Exception {
        URI uri = connector.getConnectUri();
        return uri.getPort();
    }

    @Override
    public void close() throws Exception {
        broker.stop();
        broker.waitUntilStopped();
    }
}
