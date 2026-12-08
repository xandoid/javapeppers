package io.github.xandoid.javapeppers.habanero.util.loader;

import io.github.xandoid.javapeppers.habanero.util.process.Process;

import java.util.LinkedList;
import java.util.Properties;

/**
 * A skeleton for a Process that loads records from files: as it is, it does
 * nothing.
 */
public class RecordLoader extends Process {

    //***********************************************************************
    // Constructors
    //***********************************************************************
    public RecordLoader() {
    }

    //***********************************************************************
    // Public methods and data
    //***********************************************************************
    public void initialize(LinkedList<RecordFile> list, Properties p, String uid, String pwd) {
        // TO-DO: what is this?
    }

    //***********************************************************************
    // Implementation for Runnable interface
    //***********************************************************************

    public void run() {

    }

}
