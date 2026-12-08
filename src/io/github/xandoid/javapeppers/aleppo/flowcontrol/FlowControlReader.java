package io.github.xandoid.javapeppers.aleppo.flowcontrol;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.optional;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.reader.SourceReader;
import io.github.xandoid.javapeppers.habanero.util.db.DbAccessManager;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Reads the flow-control database and produces a process token (a
 * RecordCapsule) for each flow waiting to run, as the data context of a flow
 * process. The control tables are named by the db.table.flow_trigger,
 * db.table.flow_cfg and db.table.flow_status properties, in the schema named
 * by db.etl.schema.
 * <ol>
 * <li>It reads the trigger table (usually FLOW_TRIGGER) for flows that haven't
 * finished: STATUS 'N' (new), 'E' (ended with an error) or 'I' (in
 * progress).</li>
 * <li>Each of them is handled in turn, although typically there is just
 * one.</li>
 * <li>Each flow's token has two fields, FLOW_ID and CFG_ID, which the process
 * steps use to decide whether they still need to run. Reading a flow marks it
 * 'I' (in progress) with its start time.</li>
 * </ol>
 *
 * @author gfa
 */
public class FlowControlReader extends SourceReader {

    @Override
    public boolean close() {
        try {
            if (stmt != null) {
                stmt.close();
                if (rs != null) {
                    rs.close();
                }
            }

        } catch (SQLException e) {
            logger.error(e.toString());
        }
        return true;
    }

    @Override
    public Object read() {
        RecordCapsule rc = null;
        try {
            if (rs != null && rs.next()) {
                long flow_id = rs.getLong("FLOW_ID");
                int cfg_id = rs.getInt("CFG_ID");
                rc = new RecordCapsule("record_" + flow_id + "_" + cfg_id, null);
                rc.addDataCapsule(new DataCapsule("FLOW_ID", flow_id), false);
                rc.addDataCapsule(new DataCapsule("CFG_ID", cfg_id), false);

                // Mark the start time.
                setFlowTime(flow_id, cfg_id);

            } else {
                logger.debug("ResultSet is empty:" + rs);
            }
        } catch (SQLException e) {
            logger.error(e.toString());
        }
        return rc;
    }

    @Override
    public boolean reset() {
        try {
            rs.close();
            stmt.close();
        } catch (SQLException e) {
            logger.error(e.toString());
        }
        rs = getFlows();
        return false;
    }

    @Override
    public boolean doInitialization() {
        boolean retval = false;

        if (props == null && pmap.containsKey(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FILE)) {
            props = MiscUtil.loadXMLPropertiesFile((String) pmap.get(AleppoConstants.ALEPPO_CONFIG_ALL_PARAM_FILE));
        }
        if (props != null) {
            c = buildDBConnection();
            if (c != null) {
                logger.debug("Database connection:" + c.toString());
                rs = getFlows();
                retval = true;
            }
        } else {
            logger.error("No properties available for FlowControlReader");
        }

        return retval;
    }

    //
    // Sets the starting time for the process flow specified by flow_id and cfg_id
    //
    private void setFlowTime(long flow_id, int cfg_id) {
        try {
            stmt = c.createStatement();
            String schema = props.getProperty("db.etl.schema");
            String trigger_table = props.getProperty("db.table.flow_trigger");
            logger.debug("updating flow times.");

            // Set the time and status to 'I'n progress
            stmt.executeUpdate("Update " + schema + "." + trigger_table + " set (status,start_ts)=('I',current timestamp) where flow_id=" + flow_id + " and cfg_id=" + cfg_id);
            c.commit();
        } catch (SQLException e) {
            logger.error(e.toString());
        }
    }

    // Fetches the flow_id and cfg_id for any unfinished (or unstarted ) process flows.
    private ResultSet getFlows() {
        ResultSet retval = null;
        try {
            stmt = c.createStatement();
            String schema = props.getProperty("db.etl.schema");
            String trigger_table = props.getProperty("db.table.flow_trigger");
            logger.debug("Reading dataflow steps.");
            retval = stmt.executeQuery("Select FLOW_ID,CFG_ID from " + schema + "." + trigger_table + " where STATUS in ('N','E','I')");

        } catch (SQLException e) {
            logger.error(e.toString());
        }

        return retval;
    }

    private Connection buildDBConnection() {
        Connection retval = null;

        String dburl = props.getProperty("db.url");
        String dbuser = props.getProperty("db.uid");
        String dbpwd = null;
        dbpwd = SecretResolver.password(props, "db.pwd", "true".equals(props.getProperty("db.encrypted.pwd")));
        String driver = props.getProperty("db.driver");

        DbAccessManager dbmgr = new DbAccessManager(dburl, 1, dbuser, dbpwd);
        dbmgr.registerDriver(driver);

        retval = dbmgr.getConnection(dburl, dbuser, dbpwd);

        if (retval != null) {
            logger.debug("Created connection:" + retval);
        } else {
            logger.error("Unable to create database connection.");
        }

        return retval;
    }

    ResultSet rs = null;
    Connection c = null;
    Statement stmt = null;

    Statement pstmt = null;

    private static final Logger logger = LogManager.getLogger(FlowControlReader.class);

    @Override
    public Settings settings() {
        return Settings.of(
                optional("file", "a properties file on the classpath with the flow database's db.* settings, if the connector has none").file());
    }
}
