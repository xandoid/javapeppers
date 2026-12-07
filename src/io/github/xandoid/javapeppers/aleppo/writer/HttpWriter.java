package io.github.xandoid.javapeppers.aleppo.writer;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Sends records to an HTTP endpoint. Each record, as its builder made it (for
 * example a JsonLinesBuilder line or a CsvBuilder row), is the body of a
 * request; with batch_size, several records are sent together, one per line,
 * in one request (as bulk and NDJSON endpoints expect).
 * <p>
 * Parameters, as attributes of the writer element in a dataflow config:
 * <ul>
 * <li>{@code url} (required): where to send records.</li>
 * <li>{@code method}: POST (the default), PUT or PATCH.</li>
 * <li>{@code content_type}: the Content-Type header, "application/json" by
 * default.</li>
 * <li>{@code header.NAME}: an extra request header, for example
 * {@code header.X-Api-Key="%api.key%"}.</li>
 * <li>{@code user} and {@code password}: for Basic authentication.</li>
 * <li>{@code batch_size}: records per request, 1 by default. A partial batch
 * is sent when the writer is closed.</li>
 * <li>{@code timeout_seconds}: for connecting and for each request, 30 by
 * default.</li>
 * <li>{@code retries}: how many times to retry a request that fails with a
 * connection error, a 5xx status or 429 (Too Many Requests), 0 by default.
 * Retries wait {@code retry_delay_ms} (1000 by default), doubling each time.
 * Other statuses (such as 400 or 401) aren't retried.</li>
 * </ul>
 * In url, header values, user and password, %name% is replaced by that
 * property from the connector's properties file, so secrets can stay out of
 * the dataflow config ({@code header.Authorization="Bearer %api.token%"}).
 * <p>
 * A request succeeds with any 2xx status. When one fails, write() (or
 * close(), for the last batch) returns false and the status and the start of
 * the response are logged.
 */
public class HttpWriter extends DestinationWriter {

    @Override
    public boolean write(Object data) {
        if (!initialized) {
            initialized = initializeFromParameters();
            if (!initialized) {
                return false;
            }
        }
        byte[] body = bodyOf(data);
        if (body == null) {
            return true; // nothing to send, as with the other writers
        }
        if (batchSize <= 1) {
            return send(body);
        }
        batch.add(body);
        if (batch.size() >= batchSize) {
            return flush();
        }
        return true;
    }

    /** Sends any partly filled batch. */
    @Override
    public boolean close() {
        return !initialized || flush();
    }

    /** Discards any records not yet sent. */
    @Override
    public boolean reset() {
        batch.clear();
        return true;
    }

    @Override
    public void activate() {
    }

    private boolean initializeFromParameters() {
        if (pmap == null || pmap.get("url") == null) {
            logger.error("HttpWriter needs a url parameter");
            return false;
        }
        try {
            uri = URI.create(mapped(pmap.get("url")));
            if (uri.getScheme() == null || !uri.getScheme().matches("(?i)https?")) {
                logger.error("HttpWriter's url must be http or https: " + uri);
                return false;
            }
            method = text("method", "POST").toUpperCase();
            if (!List.of("POST", "PUT", "PATCH").contains(method)) {
                logger.error("HttpWriter's method must be POST, PUT or PATCH, not " + method);
                return false;
            }
            batchSize = Integer.parseInt(text("batch_size", "1"));
            retries = Integer.parseInt(text("retries", "0"));
            retryDelayMs = Long.parseLong(text("retry_delay_ms", "1000"));
            timeout = Duration.ofSeconds(Long.parseLong(text("timeout_seconds", "30")));
        } catch (IllegalArgumentException e) { // includes NumberFormatException
            logger.error("HttpWriter has an unusable parameter: " + e.getMessage());
            return false;
        }

        headers.put("Content-Type", text("content_type", "application/json"));
        for (Map.Entry<String, Object> e : pmap.entrySet()) {
            if (e.getKey().startsWith("header.") && e.getValue() != null) {
                headers.put(e.getKey().substring("header.".length()), mapped(e.getValue()));
            }
        }
        if (pmap.get("user") != null) {
            String credentials = mapped(pmap.get("user")) + ":" + mapped(pmap.getOrDefault("password", ""));
            headers.put("Authorization", "Basic "
                    + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
        }
        client = HttpClient.newBuilder().connectTimeout(timeout)
                .followRedirects(HttpClient.Redirect.NORMAL).build();
        return true;
    }

    private String text(String key, String dflt) {
        Object v = pmap.get(key);
        return v == null ? dflt : v.toString().trim();
    }

    /** The value with %name% replaced by properties from the connector's properties file. */
    private String mapped(Object value) {
        String v = value.toString();
        Properties p = props;
        return p == null ? v : MiscUtil.mapString(p, v, "%");
    }

    /** The record as bytes without a trailing line ending, or null for an empty record. */
    private static byte[] bodyOf(Object data) {
        if (data == null) {
            return null;
        }
        if (data instanceof byte[] bytes) {
            return bytes.length == 0 ? null : bytes;
        }
        String text = data.toString();
        if (text.endsWith("\r\n")) {
            text = text.substring(0, text.length() - 2);
        } else if (text.endsWith("\n")) {
            text = text.substring(0, text.length() - 1);
        }
        return text.isEmpty() ? null : text.getBytes(StandardCharsets.UTF_8);
    }

    private boolean flush() {
        if (batch.isEmpty()) {
            return true;
        }
        ByteArrayOutputStream joined = new ByteArrayOutputStream();
        for (byte[] record : batch) {
            joined.writeBytes(record);
            joined.write('\n');
        }
        batch.clear();
        return send(joined.toByteArray());
    }

    private boolean send(byte[] body) {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri).timeout(timeout)
                .method(method, HttpRequest.BodyPublishers.ofByteArray(body));
        headers.forEach(request::header);
        HttpRequest built = request.build();

        long delay = retryDelayMs;
        for (int attempt = 0; ; attempt++) {
            String failure;
            try {
                HttpResponse<String> response = client.send(built, HttpResponse.BodyHandlers.ofString());
                int status = response.statusCode();
                if (status >= 200 && status < 300) {
                    return true;
                }
                failure = "HTTP " + status + " from " + uri + ": " + abbreviate(response.body());
                if (status != 429 && status < 500) {
                    logger.error(failure);
                    return false;
                }
            } catch (IOException e) {
                failure = "Couldn't send to " + uri + ": " + e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.error("Interrupted sending to " + uri);
                return false;
            }
            if (attempt >= retries) {
                logger.error(failure);
                return false;
            }
            logger.warn(failure + "; retrying in " + delay + " ms");
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            delay *= 2;
        }
    }

    private static String abbreviate(String s) {
        if (s == null) {
            return "";
        }
        return s.length() <= 500 ? s : s.substring(0, 500) + "...";
    }

    private boolean initialized = false;
    private HttpClient client = null;
    private URI uri = null;
    private String method = "POST";
    private final Map<String, String> headers = new LinkedHashMap<>();
    private int batchSize = 1;
    private int retries = 0;
    private long retryDelayMs = 1000;
    private Duration timeout = Duration.ofSeconds(30);
    private final List<byte[]> batch = new ArrayList<>();

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("HttpWriter");

    /** The settings this writer reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("url", "where to send records"),
                optional("method", "the HTTP method", "POST").oneOf("POST", "PUT", "PATCH"),
                optional("content_type", "the Content-Type header", "application/json"),
                prefix("header.", "an extra request header, such as header.X-Api-Key"),
                optional("user", "the user for Basic authentication"),
                optional("password", "the password for Basic authentication").secret(),
                optional("batch_size", "records per request", "1").count(),
                optional("timeout_seconds", "the time allowed to connect and for each request", "30").count(),
                optional("retries", "how many times to retry a request that fails with 5xx, 429 or a connection error", "0").count(),
                optional("retry_delay_ms", "the first wait between retries, doubling each time", "1000").count());
    }
}
