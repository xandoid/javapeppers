package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import io.github.xandoid.javapeppers.poblano.email.SMTPEmailAgent;
import org.apache.logging.log4j.LogManager;

import javax.activation.DataHandler;
import javax.activation.DataSource;
import javax.activation.FileDataSource;
import javax.mail.*;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeBodyPart;
import javax.mail.internet.MimeMessage;
import javax.mail.internet.MimeMultipart;
import java.util.Properties;
import java.util.StringTokenizer;

public class MailWriter extends DestinationWriter {

    public boolean close() {
        // TODO Auto-generated method stub
        return false;
    }

    public boolean reset() {
        // TODO Auto-generated method stub
        return false;
    }

    public boolean write(Object data) {
        boolean retval = false;
        if (!(data instanceof RecordCapsule)) {
            // Each mail is built from its own record.
            return false;
        }
        rec = (RecordCapsule) data;
        if (!initialized) {
            initialized = doInitialization(rec);
        }
        if (initialized) {
            try {

                if (props.containsKey("mail.addresses.sendto") && props.containsKey("mail.address.sentfrom")) {
                    Message msg = new MimeMessage(session);
                    msg.setFrom(new InternetAddress((String) props.get("mail.address.sentfrom")));
                    if (props.containsKey("mail.subject")) {
                        msg.setSubject((String) props.get("mail.subject"));
                    } else {
                        msg.setSubject("NO SUBJECT SUPPLIED TO SendMail");
                    }
                    String addrs = (String) props.get("mail.addresses.sendto");
                    StringTokenizer strtoks = new StringTokenizer(addrs, "|");

                    // mail.addresses.sendto is a |-separated list; mail every address.
                    while (strtoks.hasMoreTokens()) {
                        msg.addRecipient(Message.RecipientType.TO, new InternetAddress(strtoks.nextToken()));
                    }

                    BodyPart messageBodyPart = createMessageContent(rec);

                    Multipart multipart = new MimeMultipart();
                    multipart.addBodyPart(messageBodyPart);

                    if (props.containsKey("mail.send_capsule_data") && Boolean.parseBoolean((String) props.get("mail.send_capsule_data"))) {
                        // TO-DO: ?

                    }

                    if (props.containsKey("mail.attachment")) {
                        // Part two is attachment
                        messageBodyPart = new MimeBodyPart();
                        DataSource source = new FileDataSource((String) props.get("mail.attachment"));
                        messageBodyPart.setDataHandler(new DataHandler(source));
                        messageBodyPart.setFileName((String) props.get("mail.attachment"));
                        multipart.addBodyPart(messageBodyPart);
                    }

                    // Put parts in message
                    msg.setContent(multipart);

                    agent.sendMail(msg);
                    retval = true;
                }

            } catch (MessagingException e) {
                logger.error(e.toString());
            }

        }
        return retval;
    }

    protected BodyPart createMessageContent(RecordCapsule retval) {
        MimeBodyPart messageBodyPart = new MimeBodyPart();
        try {
            if (retval.getField("message") != null && !retval.getField("message").isNull()) {
                messageBodyPart.setText(retval.getField("message").getData().toString());
            } else {
                messageBodyPart.setText("no message content found.");
            }
        } catch (MessagingException e) {
            // TODO Auto-generated catch block
            e.printStackTrace();
        }
        return messageBodyPart;
    }

    public boolean doInitialization(RecordCapsule rec) {
        boolean retval = false;
        if (rec.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY) != null) {
            props = (Properties) rec.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY);
            if (props != null && props.containsKey("mail.smtp.host") && props.containsKey("mail.uid") && props.containsKey("mail.pwd")) {

                agent = new SMTPEmailAgent();
                agent.initialize((String) props.get("mail.smtp.host"), (String) props.get("mail.uid"), SecretResolver.password(props, "mail.pwd", true));
                session = agent.getSession();
                if (session != null) {
                    retval = true;
                }
            }
        }
        return retval;
    }

    private SMTPEmailAgent agent = null;
    private Session session = null;
    private RecordCapsule rec = null;
    private boolean initialized = false;
    //Properties props = null;
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("MailWriter");

    @Override
    public void activate() {
        // TODO Auto-generated method stub

    }

    /** The settings this writer reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.NONE; // its settings, if any, come from the properties file
    }
}
