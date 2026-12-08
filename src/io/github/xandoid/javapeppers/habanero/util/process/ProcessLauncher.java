package io.github.xandoid.javapeppers.habanero.util.process;

import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import java.util.Properties;

/**
 * Starts a Process, from a properties file, and reports how long it took when
 * it finishes. Subclasses create the process (createProcess).
 */
public abstract class ProcessLauncher implements ProcessListener {

    /**
     * Initializes the process launcher: loads its XML properties file and calls
     * createProcess to create the process.
     *
     * @param propFile The name of the properties file.
     * @return true if initialized.
     */
    protected boolean initialize(String propFile) {
        boolean retval = false;
        String pfile = propFile;

        logger.debug("Attempting to initialize process launcher class: " + getClass().toString());

        // There are several ways  for a property file to be
        // passed to this launcher.
        if (pfile == null) {

            // First try to find the name of the property file from
            // the environment.
            pfile = System.getProperty("process.property.file");

            // Next look for a property file based on the launcher class
            if (pfile == null) {
                pfile = MiscUtil.getBaseClassName(this) + ".properties";
                logger.debug("Using property file based on classname.properties");
            } else {
                logger.debug("Using property file specified by the system property: process.property.file");
            }
        } else {
            logger.debug("Initializing " + getClass().toString() + " with argument " + propFile);
        }

        if (pfile != null) {
            try {
                properties = MiscUtil.loadXMLPropertiesFile(pfile);
            } catch (NullPointerException npe) {
                logger.error(npe.toString());
            }

            if (properties != null) {

                logger.debug("Property file loaded: " + pfile);

                // Make sure that we have a uid and password if we need one
                if (properties.containsKey("needUIDPWD")) {
                    if (uid == null && (uid = properties.getProperty("uid")) == null) {
                        uid = MiscUtil.getUID(null, "Enter userid: ");
                    }
                    if (pwd == null && (pwd = properties.getProperty("pwd")) == null) {
                        pwd = MiscUtil.getPWD(null, "Enter password: ");
                    }
                }
                retval = true;

            } else {
                logger.error("Unable to load properties file to initialize process launcher");
            }
        }
        return retval;
    }


    protected boolean startProcess(Object arg) {
        boolean retval = false;

        // Create a process.
        process = createProcess(arg);

        // Set the processs to be observed by this launcher
        setObserver(process);

        // Spawn a thread for this process and start it
        if (process != null) {
            Thread pthread = new Thread(process);
            pthread.start();
            retval = true;
        } else {
            logger.error("No process object was instantiated");
        }

        return retval;
    }

    /**
     * Adds this launcher as a listener of the process. Only startProcess calls
     * it.
     *
     * @param process The process to listen to.
     */
    private void setObserver(Process process) {
        if (process != null) {
            logger.debug("Adding observer to " + process.toString());
            process.addProcessListener(this);
        } else {
            logger.error("Not observable process has been created.");
        }
    }

    /**
     * This method instantiates a Process Object.  The method in the ProcessLauncher
     * class needs to be implemented to create the desired type of Process.
     *
     * @return An instantiated Process object.
     */
    protected abstract Process createProcess(Object arg);

    /**
     * This is a convenience method for getting a userid and password from a
     * user as the process starts. You can avoid this method by setting the
     * protected uid and pwd variables from any class that extends the
     * ProcessLauncher class.
     */
    protected void getUIDandPWD() {
        uid = MiscUtil.getUID(System.in, "Enter userid   (enter q to exit): ");
        pwd = MiscUtil.getPWD(System.in, "Enter password (enter q to exit: ");
        if (uid.equals("q") || pwd.equals("q")) {
            System.exit(1);
        }
    }

    // ***********************************************************************
    // Implementation for ProcessListener interface
    // ***********************************************************************

    /**
     * Called when the monitored process finishes. In
     * this case, we are just outputting total processing time.
     */
    public synchronized void processFinished(Process finished, Object result) {

        StringBuilder sbuff = new StringBuilder("Total process time:");
        long elapsed = new java.util.Date().getTime() - startTime;
        if (elapsed < 60_000L) {
            sbuff.append(" " + hundredths(elapsed / 1_000.0) + " seconds ");
        } else if (elapsed < 3_600_000L) {
            sbuff.append(" " + hundredths(elapsed / 60_000.0) + " minutes ");
        } else {
            sbuff.append(" " + hundredths(elapsed / 3_600_000.0) + " hours.");
        }
        logger.debug(sbuff.toString());
    }

    /** Rounds to two decimal places, e.g. 1.2345 becomes 1.23. */
    private static double hundredths(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    protected long startTime = new java.util.Date().getTime();
    protected Process process = null;
    protected String uid = null;
    protected String pwd = null;
    protected Properties properties = null;

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("ProcessLauncher");

}
