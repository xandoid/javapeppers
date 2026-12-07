package io.github.xandoid.javapeppers.aleppo.testsupport;

import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

/**
 * A private in-memory H2 database for one test. It lives as long as this
 * object holds its own connection open, so code under test can open and close
 * connections freely. Use with try-with-resources or close it in @AfterEach.
 */
public final class TestDatabase implements AutoCloseable {

    public static final String USER = "sa";
    public static final String PASSWORD = "secret";
    public static final String DRIVER = "org.h2.Driver";

    private final String url = "jdbc:h2:mem:" + UUID.randomUUID();
    private final Connection keeper;

    public TestDatabase() throws SQLException {
        keeper = DriverManager.getConnection(url, USER, PASSWORD);
    }

    public String url() {
        return url;
    }

    /** A new connection the caller owns. */
    public Connection connect() throws SQLException {
        return DriverManager.getConnection(url, USER, PASSWORD);
    }

    /** Runs one or more statements separated by ";". */
    public TestDatabase sql(String statements) throws SQLException {
        try (Statement st = keeper.createStatement()) {
            for (String s : statements.split(";")) {
                if (!s.isBlank()) {
                    st.execute(s);
                }
            }
        }
        return this;
    }

    /** Each row of a query as column label -> value, in column order. */
    public List<Map<String, Object>> rows(String query) throws SQLException {
        List<Map<String, Object>> out = new ArrayList<>();
        try (Statement st = keeper.createStatement(); ResultSet rs = st.executeQuery(query)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    row.put(md.getColumnLabel(i), rs.getObject(i));
                }
                out.add(row);
            }
        }
        return out;
    }

    /**
     * The db.* properties the aleppo database readers and writers read,
     * prefixed with {@code keypfx}, plus any extra key/value pairs.
     */
    public Properties props(String keypfx, String... extra) {
        Properties p = new Properties();
        p.setProperty(keypfx + "db.url", url);
        p.setProperty(keypfx + "db.uid", USER);
        p.setProperty(keypfx + "db.pwd", PASSWORD);
        p.setProperty(keypfx + "db.driver", DRIVER);
        for (int i = 0; i < extra.length; i += 2) {
            p.setProperty(keypfx + extra[i], extra[i + 1]);
        }
        return p;
    }

    /**
     * A password encoded the way the database readers and writers expect an
     * "encrypted" one: MiscUtil's double base64 encoding (URL-safe, then
     * standard). Note this is encoding, not encryption.
     */
    public static String encoded(String password) {
        return MiscUtil.encodeB64String(password);
    }

    @Override
    public void close() throws SQLException {
        keeper.close();
    }
}
