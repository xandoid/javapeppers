package io.github.xandoid.javapeppers.aleppo.flowcontrol;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FlowControlWriter reports each step's FlowResult, to standard output unless told not to. */
class FlowControlWriterTest {

    /** What the writer prints for a token carrying one step's result, with these properties. */
    private static String written(String... properties) {
        Properties p = new Properties();
        for (int i = 0; i < properties.length; i += 2) {
            p.setProperty(properties[i], properties[i + 1]);
        }
        FlowResult result = new FlowResult();
        result.setProcess_result(true);
        result.setProcess_time(12L);
        RecordCapsule token = new RecordCapsule("token", null);
        token.setMetaData(AleppoConstants.ALEPPO_DC_MDATA_PROPERTIES_KEY, p);
        token.addDataCapsule(new DataCapsule("LoadOrders", result), false);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        FlowControlWriter w = new FlowControlWriter();
        w.setPrintStream(new PrintStream(out, true, StandardCharsets.UTF_8));
        assertTrue(w.write(token));
        return out.toString(StandardCharsets.UTF_8);
    }

    @Test
    void resultsArePrintedByDefault() {
        assertTrue(written().contains("LoadOrders\n\tresult: true\n\ttime: 12 milliseconds."), written());
    }

    @Test
    void toStdoutFalseStopsThePrinting() {
        // It used to look for flowcontrol.stdout and read flowcontrol.to_stdout,
        // so flowcontrol.to_stdout alone was ignored.
        assertEquals("", written("flowcontrol.to_stdout", "false"));
    }

    @Test
    void stdoutWorksAsTheOtherName() {
        assertEquals("", written("flowcontrol.stdout", "false"));
        // ...and true really means true (it used to read the other, missing, name as false).
        assertTrue(written("flowcontrol.stdout", "true").contains("LoadOrders"));
    }
}
