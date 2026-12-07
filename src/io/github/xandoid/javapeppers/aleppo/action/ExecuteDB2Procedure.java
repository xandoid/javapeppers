package io.github.xandoid.javapeppers.aleppo.action;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.habanero.util.db.DbAccessManager;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.sql.SQLException;

public class ExecuteDB2Procedure extends ExecuteDBProcedure {

    @Override
    protected boolean setParameters() {
        // TODO Auto-generated method stub
        return false;
    }

    @Override
    protected boolean executeProcedure() {
        // TODO Auto-generated method stub
        return false;
    }

    @SuppressWarnings("unused")
    @Override
    public boolean doInitialization() {
        boolean retval = true;
        if (props != null) {
            String keypfx = "";
            logger.debug("No properties for initialization");
            if (pmap.containsKey("keypfx")) {
                keypfx = (String) pmap.get("keypfx");
                logger.debug("Using keypfx: " + keypfx + " for accessing properties db.url,db.uid,db.query, and db.driver");
            }
            String dburl = props.getProperty(keypfx + "db.url"); //$NON-NLS-1$
            String dbuser = props.getProperty(keypfx + "db.uid"); //$NON-NLS-1$
            // A value from a ${...} reference is the password itself; decryptPWD is for older stored forms.
            String dbpwd = SecretResolver.fromReference(props, keypfx + "db.pwd") ? props.getProperty(keypfx + "db.pwd")
                    : decryptPWD(props.getProperty(keypfx + "db.pwd")); //$NON-NLS-1$

            proc = props.getProperty(keypfx + "db.proc");
            String driver = props.getProperty(keypfx + "db.driver"); //$NON-NLS-1$
            DbAccessManager dbmgr = new DbAccessManager(dburl, 1, dbuser, dbpwd);
            dbmgr.registerDriver(driver);

            if (dbmgr != null) {
                con = dbmgr.getConnection();
                if (con == null) {
                    logger.error("Unable to initialize connection");
                }
                try {
                    String sql = props.getProperty("db.query");
                    sql = "{call SYSIBMADM.SLEEP(1)}";
                    if (con != null) {
                        stmt = con.prepareCall(sql);
                    }

                } catch (SQLException e) {
                    // TODO Auto-generated catch block
                    e.printStackTrace();
                }
            } else {
                logger.debug("Unable to initialize db manager");
            }
        } else {
            logger.error("No properties available for initializing reader.");
            retval = false;
        }
        return retval;
    }

    private static final Logger logger = LogManager.getLogger(ExecuteDB2Procedure.class);

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("keypfx", "the prefix of the db.* properties to use"));
    }
}
