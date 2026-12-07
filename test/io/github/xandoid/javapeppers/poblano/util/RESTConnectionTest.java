package io.github.xandoid.javapeppers.poblano.util;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** RESTConnection makes GET and POST requests and returns the response text. */
class RESTConnectionTest {

    private HttpServer server;
    private final AtomicReference<String> method = new AtomicReference<>();
    private final AtomicReference<String> body = new AtomicReference<>();
    private final AtomicReference<String> auth = new AtomicReference<>();
    private final AtomicReference<String> custom = new AtomicReference<>();

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/ok", ex -> {
            record(ex);
            respond(ex, 200, "line one\nline two\n");
        });
        server.createContext("/missing", ex -> {
            record(ex);
            respond(ex, 404, "not here");
        });
        server.createContext("/slow", ex -> {
            record(ex);
            // Send the headers, then the body a moment later.
            ex.sendResponseHeaders(200, 0);
            try (OutputStream out = ex.getResponseBody()) {
                out.flush();
                Thread.sleep(300);
                out.write("late body\n".getBytes(StandardCharsets.UTF_8));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        server.start();
    }

    private void record(HttpExchange ex) throws IOException {
        method.set(ex.getRequestMethod());
        body.set(new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
        auth.set(ex.getRequestHeaders().getFirst("Authorization"));
        custom.set(ex.getRequestHeaders().getFirst("X-Test"));
    }

    private static void respond(HttpExchange ex, int status, String text) throws IOException {
        byte[] b = text.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(status, b.length);
        ex.getResponseBody().write(b);
        ex.close();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private String url(String path) {
        return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    @Test
    void getReturnsTheResponseLinesJoinedBySpaces() {
        assertEquals("line one line two ", new RESTConnection(url("/ok"), "u", "p").doRESTRequest());
        assertEquals("GET", method.get());
    }

    @Test
    void sendsBasicAuth() {
        new RESTConnection(url("/ok"), "svc", "s3cret").doRESTRequest();

        assertEquals("Basic " + Base64.getEncoder().encodeToString("svc:s3cret".getBytes(StandardCharsets.UTF_8)), auth.get());
    }

    @Test
    void bigRequestReturnsTheBodyAsIs() {
        assertEquals("line one\nline two\n", new RESTConnection(url("/ok"), "u", "p").doRESTRequestBig());
    }

    @Test
    void bigRequestReturnsTheErrorBodyForAnErrorStatus() {
        assertEquals("not here", new RESTConnection(url("/missing"), "u", "p").doRESTRequestBig());
    }

    @Test
    void aFailedRequestReturnsNull() {
        assertNull(new RESTConnection(url("/missing"), "u", "p").doRESTRequest());
    }

    @Test
    void postUsesThePostMethodAndItsHeaders() {
        RESTConnection c = new RESTConnection(url("/ok"), "u", "p");
        c.setPost();
        c.setProperty("X-Test", "yes");

        c.doRESTRequest();

        assertEquals("POST", method.get());
        assertEquals("yes", custom.get());
    }

    @Test
    void postSendsItsPayload() {
        RESTConnection c = new RESTConnection(url("/ok"), "u", "p");
        c.setPost();
        c.setPayload("{\"id\":1}");

        c.doRESTRequest();

        assertEquals("{\"id\":1}", body.get());
    }

    @Test
    void aSlowResponseIsReadInFull() {
        assertEquals("late body ", new RESTConnection(url("/slow"), "u", "p").doRESTRequest());
    }

    @Test
    void getSendsItsHeadersAndNoAuthWithoutCredentials() {
        RESTConnection c = new RESTConnection(url("/ok"), null, null);
        c.setProperty("X-Test", "yes");

        c.doRESTRequest();

        assertEquals("yes", custom.get());
        assertNull(auth.get());
    }
}
