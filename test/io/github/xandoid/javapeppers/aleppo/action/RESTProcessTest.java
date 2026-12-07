package io.github.xandoid.javapeppers.aleppo.action;

import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs RESTProcess against a local HTTP server that echoes back the raw query
 * string it received, so the tests can see exactly what URL was requested.
 */
class RESTProcessTest {

    private HttpServer server;
    private final List<String> receivedQueries = new CopyOnWriteArrayList<>();

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String query = exchange.getRequestURI().getRawQuery();
            receivedQueries.add(query);
            byte[] body = ("got " + query).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    private RESTProcess processFor(String urlTemplate) {
        RESTProcess process = new RESTProcess();
        TreeMap<String, Object> config = new TreeMap<>();
        if (urlTemplate != null) {
            config.put(RESTProcess.URL_STRING, urlTemplate);
        }
        process.initialize(config);
        return process;
    }

    private String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private static RecordCapsule record(String field, String value) {
        RecordCapsule rec = new RecordCapsule("rec", null);
        rec.addDataCapsule(new DataCapsule(field, value), false);
        return rec;
    }

    private static String response(RecordCapsule rec) {
        return rec.getField(RESTProcess.REST_RESPONSE).getData().toString();
    }

    @Test
    void buildsUrlFromEachRecordNotJustTheFirst() {
        RESTProcess process = processFor(baseUrl() + "/s?city=%CITY%");

        RecordCapsule first = process.processRecord(record("CITY", "Boston"));
        RecordCapsule second = process.processRecord(record("CITY", "Denver"));

        assertEquals(List.of("city=Boston", "city=Denver"), receivedQueries);
        assertEquals("got city=Boston", response(first).trim());
        assertEquals("got city=Denver", response(second).trim());
    }

    @Test
    void encodesSubstitutedValues() {
        RESTProcess process = processFor(baseUrl() + "/s?city=%CITY%&x=1");

        process.processRecord(record("CITY", "São Paulo & co"));
        process.processRecord(record("CITY", "{bad|chars}#frag"));

        // The value's '&' and '#' must not split the query or start a
        // fragment; the template's own '&x=1' must survive untouched.
        assertEquals(List.of(
                "city=S%C3%A3o+Paulo+%26+co&x=1",
                "city=%7Bbad%7Cchars%7D%23frag&x=1"), receivedQueries);
    }

    @Test
    void missingUrlGivesNoResponseInsteadOfThrowing() {
        RESTProcess process = processFor(null);

        RecordCapsule rec = process.processRecord(record("CITY", "Boston"));

        assertEquals("No response", response(rec));
        assertTrue(receivedQueries.isEmpty());
    }
}
