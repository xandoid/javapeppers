package com.codeondemand.javapeppers.poblano.email;

import com.codeondemand.javapeppers.testsupport.ClasspathProperties;
import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.GreenMailUtil;
import com.icegreen.greenmail.util.ServerSetupTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.mail.Message;
import javax.mail.Multipart;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeMessage;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * poblano's SendMail: a command-line mailer driven by a classpath properties
 * file. Runs against GreenMail, an in-process SMTP server.
 */
class SendMailTest {

    @TempDir
    Path dir;

    private GreenMail smtp;

    @BeforeEach
    void startSmtp() {
        smtp = new GreenMail(ServerSetupTest.SMTP.dynamicPort());
        smtp.start();
        smtp.setUser("sender@example.com", "sender", "secret");
    }

    @AfterEach
    void stopSmtp() {
        smtp.stop();
        System.clearProperty("STATUS");
    }

    private Properties props(String... extra) {
        Properties p = new Properties();
        p.setProperty("mail.smtp.host", "localhost");
        p.setProperty("mail.smtp.port", String.valueOf(smtp.getSmtp().getPort()));
        p.setProperty("mail.uid", "sender");
        p.setProperty("mail.pwd", "secret");
        p.setProperty("mailfrom", "flow@example.com");
        p.setProperty("mailto", "ops@example.com|dev@example.com");
        p.setProperty("mail.subject", "Nightly load");
        for (int i = 0; i < extra.length; i += 2) {
            p.setProperty(extra[i], extra[i + 1]);
        }
        return p;
    }

    private MimeMessage send(Properties p) {
        try (ClasspathProperties file = ClasspathProperties.write(p)) {
            new SendMail().sendMail(file.name());
        }
        return smtp.getReceivedMessages()[0];
    }

    @Test
    void mailsEveryAddressWithTheSubjectAndBody() throws Exception {
        MimeMessage m = send(props("mail.body.txt", "All rows loaded."));

        assertEquals("Nightly load", m.getSubject());
        assertEquals(List.of("ops@example.com", "dev@example.com"),
                Arrays.stream(m.getRecipients(Message.RecipientType.TO)).map(a -> ((InternetAddress) a).getAddress()).toList());
        assertTrue(GreenMailUtil.getBody(m).contains("All rows loaded."));
    }

    @Test
    void fillsInDateAndStatusTokens() throws Exception {
        System.setProperty("STATUS", "OK");

        MimeMessage m = send(props("mail.subject", "Load %STATUS% for %DT%"));

        assertEquals("Load OK for " + LocalDate.now(), m.getSubject());
    }

    @Test
    void appendsABodyFileAndSetsReplyTo() throws Exception {
        Path bodyFile = Files.writeString(dir.resolve("body.txt"), "  first line  \nsecond line\n");

        MimeMessage m = send(props("mail.body.txt", "Intro", "mail.body.file", bodyFile.toString(),
                "replyTo", "help@example.com"));

        String body = GreenMailUtil.getBody(m);
        assertTrue(body.contains("Intro"), body);
        assertTrue(body.contains("first line"), body);
        assertTrue(body.contains("second line"), body);
        assertEquals("help@example.com", ((InternetAddress) m.getReplyTo()[0]).getAddress());
    }

    @Test
    void attachesAFile() throws Exception {
        Path report = Files.writeString(dir.resolve("report.csv"), "a,b\n");

        MimeMessage m = send(props("attachment", report.toString()));

        assertEquals(2, ((Multipart) m.getContent()).getCount());
    }

    @Disabled("Bug: the attachment is named by its full local path (for example "
            + "/home/user/reports/report.csv), which shows recipients the sender's "
            + "directory layout, rather than by its file name.")
    @Test
    void anAttachmentIsNamedByItsFileName() throws Exception {
        Path report = Files.writeString(dir.resolve("report.csv"), "a,b\n");

        MimeMessage m = send(props("attachment", report.toString()));

        assertEquals("report.csv", ((Multipart) m.getContent()).getBodyPart(1).getFileName());
    }

    @Disabled("Bug: a properties file without mail.subject makes sendMail() throw a "
            + "NullPointerException (copying the null subject) instead of sending.")
    @Test
    void aMissingSubjectDoesNotThrow() {
        Properties p = props();
        p.remove("mail.subject");

        assertDoesNotThrow(() -> send(p));
    }
}
