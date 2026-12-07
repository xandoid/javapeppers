package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import io.github.xandoid.javapeppers.poblano.email.SMTPEmailAgent;
import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.GreenMailUtil;
import com.icegreen.greenmail.util.ServerSetupTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.mail.Message;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeMessage;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MailWriter sends an email per record through SMTPEmailAgent, configured
 * from the dataflow's properties (carried as record metadata). Runs against
 * GreenMail, an in-process SMTP server.
 */
class MailWriterTest {

    private GreenMail smtp;
    private String originalPort;

    @BeforeEach
    void startSmtp() {
        smtp = new GreenMail(ServerSetupTest.SMTP.dynamicPort());
        smtp.start();
        // The account the tests log in with (uid "sender", password "secret").
        smtp.setUser("sender@example.com", "sender", "secret");
        // SMTPEmailAgent.initialize(host, uid, pwd) - the path MailWriter uses -
        // takes the port from the system properties.
        originalPort = System.getProperty("mail.smtp.port");
        System.setProperty("mail.smtp.port", String.valueOf(port()));
    }

    @AfterEach
    void stopSmtp() {
        smtp.stop();
        if (originalPort == null) {
            System.clearProperty("mail.smtp.port");
        } else {
            System.setProperty("mail.smtp.port", originalPort);
        }
    }

    private int port() {
        return smtp.getSmtp().getPort();
    }

    private static Properties mailProps(String sendTo) {
        Properties p = new Properties();
        p.setProperty("mail.smtp.host", "localhost");
        p.setProperty("mail.uid", "sender");
        p.setProperty("mail.pwd", MiscUtil.encodeB64String("secret"));
        p.setProperty("mail.address.sentfrom", "flow@example.com");
        p.setProperty("mail.addresses.sendto", sendTo);
        p.setProperty("mail.subject", "Nightly load");
        return p;
    }

    /** A record carrying the mail properties as metadata, as a connector would add them. */
    private static RecordCapsule mailRecord(Properties props, String message) {
        RecordCapsule rec = record("message", message);
        rec.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY, props);
        return rec;
    }

    private static List<String> recipients(MimeMessage m) throws Exception {
        return Arrays.stream(m.getRecipients(Message.RecipientType.TO))
                .map(a -> ((InternetAddress) a).getAddress()).toList();
    }

    // ---- SMTPEmailAgent (the path that works today) -----------------------------

    @Test
    void smtpAgentSendsAMessageWhenSetUpFromProperties() throws Exception {
        Properties props = new Properties();
        props.setProperty("mail.smtp.host", "localhost");
        props.setProperty("mail.smtp.port", String.valueOf(port()));
        props.setProperty("mail.uid", "sender");
        props.setProperty("mail.pwd", "secret");
        SMTPEmailAgent agent = new SMTPEmailAgent();
        assertTrue(agent.initialize(props));

        MimeMessage msg = new MimeMessage(agent.getSession());
        msg.setFrom(new InternetAddress("flow@example.com"));
        msg.addRecipient(Message.RecipientType.TO, new InternetAddress("ops@example.com"));
        msg.setSubject("hello");
        msg.setText("body");
        assertTrue(agent.sendMail(msg));
        agent.finished();

        MimeMessage got = smtp.getReceivedMessages()[0];
        assertEquals("hello", got.getSubject());
        assertEquals("body", GreenMailUtil.getBody(got).trim());
    }

    // ---- MailWriter -------------------------------------------------------------

    @Test
    void sendsTheRecordsMessage() throws Exception {
        MailWriter w = new MailWriter();

        assertTrue(w.write(mailRecord(mailProps("ops@example.com"), "load finished")));

        MimeMessage got = smtp.getReceivedMessages()[0];
        assertEquals("Nightly load", got.getSubject());
        assertEquals(List.of("ops@example.com"), recipients(got));
        assertTrue(GreenMailUtil.getBody(got).contains("load finished"));
    }

    @Test
    void aPasswordFromAReferenceIsUsedAsIs() throws Exception {
        // MailWriter always base64-decodes mail.pwd, except a value from a ${...}
        // reference, which is the password itself.
        System.setProperty("mwt.pwd", "secret");
        try {
            Properties props = mailProps("ops@example.com");
            props.setProperty("mail.pwd", "${sysprop:mwt.pwd}");
            Properties loaded = SecretResolver.resolveProperties(props); // as loading a properties file does

            assertTrue(new MailWriter().write(mailRecord(loaded, "load finished")));

            assertEquals(1, smtp.getReceivedMessages().length);
        } finally {
            System.clearProperty("mwt.pwd");
        }
    }

    @Test
    void eachMailCarriesItsOwnRecordsMessage() throws Exception {
        MailWriter w = new MailWriter();
        Properties props = mailProps("ops@example.com");

        w.write(mailRecord(props, "first"));
        w.write(mailRecord(props, "second"));

        assertTrue(GreenMailUtil.getBody(smtp.getReceivedMessages()[1]).contains("second"));
    }

    @Test
    void everyAddressInTheListReceivesTheMail() throws Exception {
        MailWriter w = new MailWriter();

        w.write(mailRecord(mailProps("ops@example.com|dev@example.com"), "load finished"));

        assertEquals(List.of("ops@example.com", "dev@example.com"), recipients(smtp.getReceivedMessages()[0]));
    }
}
