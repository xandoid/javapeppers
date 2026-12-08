package io.github.xandoid.javapeppers.habanero.util.db;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.TimerTask;

/**
 * A timer task that commits a database connection, for committing on a
 * schedule.
 */
public class DBCommitTimerTask extends TimerTask {

    public DBCommitTimerTask(Connection con) {
        myCon = con;
    }

    @Override
    public void run() {
        try {
            if (myCon != null && !myCon.isClosed()) {
                synchronized (myCon) {
                    myCon.commit();
                    done = true;
                }
            }
        } catch (SQLException e) {
            e.printStackTrace();
        }
    }

    public synchronized boolean isDone() {
        return done;
    }

    protected Connection myCon = null;
    protected boolean done = false;
}
