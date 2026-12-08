package io.github.xandoid.javapeppers.habanero.util.db;

import java.sql.Connection;

/**
 * Wraps a Connection so it can be shared, counting how many users it currently
 * has.
 *
 * @author gfa
 */
public class DbConnection {

    /**
     * @param c The java.sql.Connection to wrap.
     */
    public DbConnection(Connection c) {
        connection = c;
    }

    /**
     * Decrements the use count and returns the new count.
     *
     * @return The decremented use count.
     */
    public int decrementUseCount() {
        useCount -= 1;
        return useCount;
    }

    /**
     * Returns the Connection object being used.
     *
     * @return The Connection object being used.
     */
    public Connection getConnection() {
        return connection;
    }

    /**
     * Returns the current use count.
     *
     * @return The current use count.
     */
    public int getUseCount() {
        return useCount;
    }

    /**
     * Sets the Connection object for this class.
     *
     * @param c The Connection object to use.
     */
    public void setConnection(Connection c) {
        connection = c;
    }

    /**
     * Allows setting of the use count.
     *
     * @param count The new use count to use.
     */
    public void setUseCount(int count) {
        useCount = count;
    }

    //***********************************************************************
    // Protected methods and data
    //***********************************************************************

    //***********************************************************************
    // Private data and methods
    //***********************************************************************
    private int useCount = 10000;
    private Connection connection = null;
}
