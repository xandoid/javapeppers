package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;
import io.github.xandoid.javapeppers.habanero.util.db.DbAccessManager;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.StringTokenizer;

/**
 * Runs a prepared database statement for each record whose first output field
 * is still empty: the fields setting names the record fields for its
 * parameters, in order, and output the fields to put its results in. The
 * connection and statement come from the db.* properties (see keypfx).
 */
public class ExecutePreparedStatement extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {
        ArrayList<String> params = new ArrayList<>();
        for (String field : fields) {
            params.add("%" + input.getField(field).getData().toString() + "%");
        }
        setParameters(params);
        if (input.getField(output.get(0)).getData() == null || input.getField(output.get(0)).getData().toString().equals("")) {
            executeStatement(input);
        }
        return input;
    }

    @Override
    public boolean doInitialization() {
        boolean retval = true;
        if (pmap.get("keypfx") != null) {
            keypfx = (String) pmap.get("keypfx");
        }

        String dburl = props.getProperty(keypfx + "db.url");
        String dbuser = props.getProperty(keypfx + "db.uid");
        // A value from a ${...} reference is the password itself; decryptPWD is for older stored forms.
            String dbpwd = SecretResolver.fromReference(props, keypfx + "db.pwd") ? props.getProperty(keypfx + "db.pwd")
                    : decryptPWD(props.getProperty(keypfx + "db.pwd"));

        String driver = props.getProperty(keypfx + "db.driver");
        DbAccessManager dbmgr = new DbAccessManager(dburl, 1, dbuser, dbpwd);
        dbmgr.registerDriver(driver);

        String query = props.getProperty(keypfx + "db.query");

        Connection con = dbmgr.getConnection(dburl);
        if (con != null) {
            try {
                stmt = con.prepareStatement(query);
            } catch (SQLException e) {
                e.printStackTrace();
            }
        }

        if (pmap.containsKey("fields")) {
            StringTokenizer stok = new StringTokenizer((String) pmap.get("fields"), "|");
            while (stok.hasMoreTokens()) {
                fields.add(stok.nextToken());
            }
        }

        if (pmap.containsKey("output")) {
            StringTokenizer stok = new StringTokenizer((String) pmap.get("output"), "|");
            while (stok.hasMoreTokens()) {
                output.add(stok.nextToken());
            }
        }
        return retval;
    }

    protected boolean setParameters(ArrayList<String> p) {
        boolean retval = false;
        try {

            for (int i = 0; i < p.size(); i++) {
                stmt.setString(i + 1, p.get(i));
            }
            retval = true;
        } catch (SQLException e) {
            e.printStackTrace();
        }
        return retval;
    }

    protected boolean executeStatement(RecordCapsule input) {
        boolean retval = true;
        try {
            stmt.execute();
            ResultSet rs = stmt.getResultSet();
            if (rs.next()) {
                input.getField(output.get(0)).setData(rs.getString(1));
                input.getField(output.get(1)).setData(rs.getString(2));
                if (rs.next()) {
                    StringBuilder sb = new StringBuilder();
                    do {
                        sb.append(rs.getString(1) + ":" + rs.getString(2) + "|");
                    } while (rs.next());
                    input.addDataCapsule(new DataCapsule("extra", sb.toString()), false);
                } else {
                    input.addDataCapsule(new DataCapsule("extra", ""), false);
                }
            } else {
                input.getField(output.get(0)).setData("UNKNOWN");
                input.getField(output.get(1)).setData("UNKNOWN");
            }
        } catch (SQLException e) {
            e.printStackTrace();
        }
        return retval;
    }

    protected String decryptPWD(String input) {

        // Not doing anything for now.

        return input;
    }

    protected Connection con = null;
    protected String proc = null;
    protected PreparedStatement stmt = null;
    protected String keypfx = "";
    protected ArrayList<String> fields = new ArrayList<>();
    protected ArrayList<String> output = new ArrayList<>();

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("keypfx", "the prefix of the db.* properties to use"),
                optional("fields", "the record fields for the statement's parameters, in order, separated by |"),
                optional("output", "the fields to put the results in, separated by |"));
    }
}
