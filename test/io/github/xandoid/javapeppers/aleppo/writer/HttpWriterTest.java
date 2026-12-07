package io.github.xandoid.javapeppers.aleppo.writer;

import io.github.xandoid.javapeppers.aleppo.connector.RecordConnector;
import io.github.xandoid.javapeppers.aleppo.process.ConfigurationLoader;
import io.github.xandoid.javapeppers.aleppo.process.ProcessLauncher;
import io.github.xandoid.javapeppers.testsupport.ClasspathProperties;
import io.github.xandoid.javapeppers.testsupport.LogCapture;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ConcurrentLinkedQueue;

import static io.github.xandoid.javapeppers.aleppo.testsupport.Readers.params;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** HttpWriter, against a local HTTP server that records what it receives. */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class HttpWriterTest {

    /** One request the server received. */
    record Received(String method, String path, String contentType, String authorization,
                    String apiKey, String body) {
    }

    private HttpServer server;
    private final List<Received> received = Collections.synchronizedList(new ArrayList<>());
    /** Statuses to answer with, in order; 200 once they run out. */
    private final ConcurrentLinkedQueue<Integer> statuses = new ConcurrentLinkedQueue<>();

    @TempDir
    Path dir;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            var h = exchange.getRequestHeaders();
            received.add(new Received(exchange.getRequestMethod(), exchange.getRequestURI().toString(),
                    h.getFirst("Content-Type"), h.getFirst("Authorization"), h.getFirst("X-Api-Key"),
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            Integer status = statuses.poll();
            byte[] reply = (status == null || status < 300 ? "ok" : "rejected: bad things").getBytes();
            exchange.sendResponseHeaders(status == null ? 200 : status, reply.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(reply);
            }
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    private String url(String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    private HttpWriter writer(Properties props, String... params) {
        HttpWriter w = new HttpWriter();
        w.setPmap(params(params));
        w.setProperties(props);
        return w;
    }

    private HttpWriter writer(String... params) {
        return writer(new Properties(), params);
    }

    @Test
    void postsEachRecordAsJsonWithoutItsLineEnding() {
        HttpWriter w = writer("url", url("/events"));

        assertTrue(w.write("{\"id\":1}\n"));
        assertTrue(w.write("{\"id\":2}"));
        assertTrue(w.close());

        assertEquals(2, received.size());
        Received first = received.get(0);
        assertEquals("POST", first.method());
        assertEquals("/events", first.path());
        assertEquals("application/json", first.contentType());
        assertEquals("{\"id\":1}", first.body());
        assertEquals("{\"id\":2}", received.get(1).body());
    }

    @Test
    void methodContentTypeAndHeadersCanBeSet() {
        HttpWriter w = writer("url", url("/x"), "method", "put", "content_type", "text/csv",
                "header.X-Api-Key", "k123");

        assertTrue(w.write("a,b\n"));

        Received r = received.get(0);
        assertEquals("PUT", r.method());
        assertEquals("text/csv", r.contentType());
        assertEquals("k123", r.apiKey());
    }

    @Test
    void secretsComeFromTheProperties() {
        Properties props = new Properties();
        props.setProperty("api.key", "from-props");
        props.setProperty("http.pwd", "s3cret");
        HttpWriter w = writer(props, "url", url("/x"), "header.X-Api-Key", "%api.key%",
                "user", "svc", "password", "%http.pwd%");

        assertTrue(w.write("{}"));

        Received r = received.get(0);
        assertEquals("from-props", r.apiKey());
        assertEquals("Basic " + Base64.getEncoder().encodeToString("svc:s3cret".getBytes()), r.authorization());
    }

    @Test
    void batchesAreSentOneRecordPerLineAndTheRestOnClose() {
        HttpWriter w = writer("url", url("/bulk"), "batch_size", "2", "content_type", "application/x-ndjson");

        assertTrue(w.write("{\"id\":1}\n"));
        assertEquals(0, received.size(), "waits for a full batch");
        assertTrue(w.write("{\"id\":2}\n"));
        assertTrue(w.write("{\"id\":3}\n"));
        assertEquals(1, received.size());
        assertTrue(w.close());

        assertEquals(List.of("{\"id\":1}\n{\"id\":2}\n", "{\"id\":3}\n"),
                received.stream().map(Received::body).toList());
    }

    @Test
    void resetDiscardsTheUnsentBatch() {
        HttpWriter w = writer("url", url("/bulk"), "batch_size", "5");

        w.write("a");
        assertTrue(w.reset());
        assertTrue(w.close());

        assertEquals(0, received.size());
    }

    @Test
    void emptyRecordsAreNotSent() {
        HttpWriter w = writer("url", url("/x"));

        assertTrue(w.write(""));
        assertTrue(w.write(null));
        assertTrue(w.write("\n"));

        assertEquals(0, received.size());
    }

    @Test
    void aClientErrorFailsTheWriteWithoutRetryingAndIsLogged() {
        statuses.add(400);
        HttpWriter w = writer("url", url("/x"), "retries", "3", "retry_delay_ms", "1");

        try (LogCapture log = LogCapture.of("HttpWriter")) {
            assertFalse(w.write("{}"));
            String messages = String.join("\n", log.messages());
            assertTrue(messages.contains("HTTP 400") && messages.contains("rejected: bad things"), messages);
        }
        assertEquals(1, received.size());
    }

    @Test
    void serverErrorsAndTooManyRequestsAreRetried() {
        statuses.add(503);
        statuses.add(429);
        HttpWriter w = writer("url", url("/x"), "retries", "2", "retry_delay_ms", "1");

        assertTrue(w.write("{}"));

        assertEquals(3, received.size());
    }

    @Test
    void retriesGiveUpEventually() {
        statuses.add(500);
        statuses.add(500);
        HttpWriter w = writer("url", url("/x"), "retries", "1", "retry_delay_ms", "1");

        assertFalse(w.write("{}"));
        assertEquals(2, received.size());
    }

    @Test
    void anUnreachableServerFailsTheWrite() {
        int port = server.getAddress().getPort();
        server.stop(0);
        HttpWriter w = writer("url", "http://127.0.0.1:" + port + "/x", "timeout_seconds", "2");

        assertFalse(w.write("{}"));
    }

    @Test
    void unusableSettingsAreRejected() {
        assertFalse(writer().write("{}"), "no url");
        assertFalse(writer("url", "ftp://example.com/x").write("{}"));
        assertFalse(writer("url", url("/x"), "method", "DELETE").write("{}"));
        assertFalse(writer("url", url("/x"), "batch_size", "many").write("{}"));
        assertEquals(0, received.size());
    }

    @Test
    void worksInADataflowConfig() throws Exception {
        Path in = Files.writeString(dir.resolve("in.csv"), "1,Ann\n2,Bo\n");
        Properties secrets = new Properties();
        secrets.setProperty("api.key", "cfg-key");
        try (ClasspathProperties file = ClasspathProperties.write(secrets)) {
            String config = """
                    <dataflow>
                      <connector class="io.github.xandoid.javapeppers.aleppo.connector.RecordConnector" file="%s">
                        <source class="io.github.xandoid.javapeppers.aleppo.source.RecordSource">
                          <reader class="io.github.xandoid.javapeppers.aleppo.reader.FileSourceReader" file="%s"/>
                          <parser class="io.github.xandoid.javapeppers.aleppo.parser.DelimiterParser" delimiter=","/>
                        </source>
                        <destination>
                          <builder class="io.github.xandoid.javapeppers.aleppo.builder.JsonLinesBuilder"/>
                          <writer class="io.github.xandoid.javapeppers.aleppo.writer.HttpWriter"
                                  url="%s" batch_size="10" header.X-Api-Key="%%api.key%%"/>
                        </destination>
                      </connector>
                    </dataflow>
                    """.formatted(file.name(), in, url("/load"));

            ArrayList<RecordConnector> connectors = new ConfigurationLoader().initializeWithString(config);
            assertNotNull(connectors, "config should load");
            assertTrue(new ProcessLauncher().process(connectors));
        }

        assertEquals(1, received.size(), "both records in one batch, sent on close");
        assertEquals("cfg-key", received.get(0).apiKey());
        assertEquals("{\"FIELD1\":\"1\",\"FIELD2\":\"Ann\"}\n{\"FIELD1\":\"2\",\"FIELD2\":\"Bo\"}\n",
                received.get(0).body());
    }
}
