package io.github.xandoid.javapeppers.poblano.email;

import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import javax.mail.Message;
import javax.mail.MessagingException;
import javax.mail.Session;
import javax.mail.Transport;
import java.util.Properties;

/**
 * Sends mail through an SMTP server, with the host, user and password from
 * properties (mail.smtp.host, mail.uid, mail.pwd) or given directly.
 */
public class SMTPEmailAgent {

    /**
     * Closes the current connection to the SMTP server.
     */
    public void finished() {
        if (tr != null && tr.isConnected()) {
            try {
                tr.close();
            } catch (MessagingException e) {
                logger.error(e.toString());
            }
        }
    }

    /**
     * Sends a message.
     *
     * @param msg The message to send.
     * @return true if it was sent.
     */
    public boolean sendMail(Message msg) {
        boolean retval = false;
        try {
            if (tr != null && tr.isConnected()) {
                tr.sendMessage(msg, msg.getAllRecipients());
                retval = true;
            }
        } catch (MessagingException e) {
            logger.error(e.toString());
        }
        return retval;
    }

    public Session getSession() {
        return s;
    }

    public boolean initialize(Properties props) {
        boolean retval = false;
        if (props != null) {
            String host = props.getProperty("mail.smtp.host");
            String uid = props.getProperty("mail.uid");
            String pwd = SecretResolver.password(props, "mail.pwd",
                    Boolean.parseBoolean(props.getProperty("mail.encrypted.pwd")));
            if (host != null && uid != null & pwd != null) {
                try {
                    s = Session.getInstance(props);
                    tr = s.getTransport("smtp");
                    tr.connect(host, uid, pwd);
                    retval = true;
                } catch (MessagingException e) {
                    e.printStackTrace();
                }
            }
        }
        return retval;
    }

    public boolean initialize(String host, String uid, String pwd) {
        boolean retval = false;

        try {
            if (host != null && uid != null && pwd != null) {
                Properties props = (Properties) System.getProperties().clone();
                props.put("mail.smtp.host", host);
                // Assign the field: getSession() returns it (a local here left it null).
                s = Session.getInstance(props);
                tr = s.getTransport("smtp");
                tr.connect(host, uid, pwd);
                retval = true;
            }
        } catch (MessagingException e) {
            logger.error(e.toString());
        }
        return retval;
    }

    private Session s = null;
    private Transport tr = null;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("SMTPEmailAgent");
}
