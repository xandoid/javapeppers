package io.github.xandoid.javapeppers.aleppo.action;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import com.icegreen.greenmail.util.GreenMail;
import com.icegreen.greenmail.util.GreenMailUtil;
import com.icegreen.greenmail.util.ServerSetupTest;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.mail.Message;
import javax.mail.Multipart;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeMessage;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.field;
import static io.github.xandoid.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** SendMail (against GreenMail) and SOAPHTTPProcess (against a local HTTP server). */
class SendMailAndSoapTest {

    @TempDir
    Path dir;

    // ---- SendMail -----------------------------------------------------------------

    private GreenMail smtp;
    private String originalPort;

    @BeforeEach
    void startSmtp() {
        smtp = new GreenMail(ServerSetupTest.SMTP.dynamicPort());
        smtp.start();
        smtp.setUser("sender@example.com", "sender", "secret");
        // SendMail connects through SMTPEmailAgent.initialize(host, uid, pwd),
        // which takes the port from the system properties.
        originalPort = System.getProperty("mail.smtp.port");
        System.setProperty("mail.smtp.port", String.valueOf(smtp.getSmtp().getPort()));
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

    private static TreeMap<String, Object> mailParams(String... extra) {
        TreeMap<String, Object> p = params("mail.smtp.host", "localhost", "mail.uid", "sender",
                "mail.pwd", MiscUtil.encodeB64String("secret"),
                "mail.address.sentfrom", "flow@example.com",
                "mail.addresses.sendto", "ops@example.com|dev@example.com",
                "mail.subject", "Load finished");
        p.putAll(params(extra));
        return p;
    }

    @Test
    void sendMailMailsTheRecordsMessageToEveryAddress() throws Exception {
        SendMail a = new SendMail();
        a.initialize(mailParams());
        RecordCapsule rec = record("message", "42 rows loaded");

        assertSame(rec, a.processRecord(rec));

        MimeMessage got = smtp.getReceivedMessages()[0];
        assertEquals("Load finished", got.getSubject());
        assertEquals(List.of("ops@example.com", "dev@example.com"),
                Arrays.stream(got.getRecipients(Message.RecipientType.TO)).map(x -> ((InternetAddress) x).getAddress()).toList());
        assertTrue(GreenMailUtil.getBody(got).contains("42 rows loaded"));
    }

    @Test
    void sendMailFallsBackToTheConfiguredMessage() throws Exception {
        SendMail a = new SendMail();
        a.initialize(mailParams("message", "configured text"));

        a.processRecord(record("N", 1));

        assertTrue(GreenMailUtil.getBody(smtp.getReceivedMessages()[0]).contains("configured text"));
    }

    @Test
    void sendMailAttachesAFile() throws Exception {
        Path report = Files.writeString(dir.resolve("report.csv"), "a,b\n");
        SendMail a = new SendMail();
        a.initialize(mailParams("mail.attachment", report.toString()));

        a.processRecord(record("message", "see attached"));

        Multipart parts = (Multipart) smtp.getReceivedMessages()[0].getContent();
        assertEquals(2, parts.getCount());
        assertEquals("report.csv", parts.getBodyPart(0).getFileName());
    }

    @Test
    void sendMailAttachesOnlyTheFilesMatchingThePattern() throws Exception {
        Path attachments = Files.createDirectories(dir.resolve("out"));
        Files.writeString(attachments.resolve("report-1.csv"), "1");
        Files.writeString(attachments.resolve("report-2.csv"), "2");
        Files.writeString(attachments.resolve("private-notes.txt"), "do not send");
        SendMail a = new SendMail();
        a.initialize(mailParams("mail.attachment.dir", attachments.toString(), "mail.attachment.pattern", "report"));

        a.processRecord(record("message", "see attached"));

        Multipart parts = (Multipart) smtp.getReceivedMessages()[0].getContent();
        List<String> names = new java.util.ArrayList<>();
        for (int i = 0; i < parts.getCount(); i++) {
            if (parts.getBodyPart(i).getFileName() != null) {
                names.add(parts.getBodyPart(i).getFileName());
            }
        }
        assertEquals(List.of("report-1.csv", "report-2.csv"), names);
    }

    // ---- SOAPHTTPProcess ----------------------------------------------------------

    @Test
    void soapProcessPostsTheFilledInTemplateAndKeepsTheResponse() throws Exception {
        AtomicReference<String> received = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            received.set(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] body = "<ok/>".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        server.start();
        try {
            Path template = Files.writeString(dir.resolve("request.xml"), "<order>\n  <id>%ID%</id>\n</order>\n");
            SOAPHTTPProcess a = new SOAPHTTPProcess();
            a.initialize(params("file", template.toString(),
                    "url", "http://127.0.0.1:" + server.getAddress().getPort() + "/soap"));

            RecordCapsule out = assertDoesNotThrow(() -> a.processRecord(record("ID", "42")));

            assertTrue(received.get().contains("<order><id>42</id></order>"), received.get());
            assertEquals("<ok/>", field(out, "SOAP_RESPONSE"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void soapProcessSendsBasicAuthWhenGivenAUserid() throws Exception {
        AtomicReference<String> auth = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            auth.set(ex.getRequestHeaders().getFirst("Authorization"));
            ex.getRequestBody().readAllBytes();
            byte[] body = "<ok/>".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        server.start();
        try {
            Path template = Files.writeString(dir.resolve("request.xml"), "<ping/>\n");
            SOAPHTTPProcess a = new SOAPHTTPProcess();
            a.initialize(params("file", template.toString(), "userid", "svc", "pwd", "s3cret",
                    "url", "http://127.0.0.1:" + server.getAddress().getPort() + "/soap"));

            a.processRecord(record("N", 1));

            assertEquals("Basic " + java.util.Base64.getEncoder().encodeToString("svc:s3cret".getBytes(StandardCharsets.UTF_8)),
                    auth.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void soapProcessLeavesTheJvmTrustStoreAloneWithoutTrustStoreSet() throws Exception {
        // It used to guess a trust store from PATH and set it JVM-wide. Whether
        // that guess fired depended on PATH, so this mainly guards against it
        // coming back.
        assumeTrue(System.getenv("TRUST_STORE") == null, "TRUST_STORE is set in this environment");
        String before = System.getProperty("javax.net.ssl.trustStore");
        Path template = Files.writeString(dir.resolve("request.xml"), "<ping/>\n");

        new SOAPHTTPProcess().initialize(params("file", template.toString(), "url", "http://127.0.0.1:1/soap"));

        assertEquals(before, System.getProperty("javax.net.ssl.trustStore"));
    }
}
