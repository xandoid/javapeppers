package io.github.xandoid.javapeppers.aleppo.action;

import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordProcessor;

import java.sql.CallableStatement;
import java.sql.Connection;

/**
 * The base of process steps that call a database stored procedure. Subclasses
 * connect, set the procedure's parameters and call it.
 */
public abstract class ExecuteDBProcedure extends RecordProcessor {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {

        return input;
    }

    @Override
    public abstract boolean doInitialization();

    protected abstract boolean setParameters();

    protected abstract boolean executeProcedure();

    protected String decryptPWD(String input) {
        return input;
    }

    protected Connection con = null;
    protected String proc = null;
    protected CallableStatement stmt = null;


}
