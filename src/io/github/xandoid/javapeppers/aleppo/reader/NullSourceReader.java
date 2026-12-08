package io.github.xandoid.javapeppers.aleppo.reader;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

/**
 * The NullSourceReader produces records that don't come from any source. If
 * the fieldname and fieldvalue settings are given, each record has a field of
 * that name holding that value, for the process steps downstream to use.
 * <p>
 * Each record is named record_x, where x starts at zero and goes up by one for
 * each record.
 *
 * @author gfa
 */
public class NullSourceReader extends SourceReader {

    @Override
    public boolean close() {
        return true;
    }

    @Override
    public Object read() {
        RecordCapsule rc = new RecordCapsule("record_" + counter++, null);
        if (pmap.containsKey("fieldname")) {
            DataCapsule dc = new DataCapsule((String) pmap.get("fieldname"), null);
            if (pmap.containsKey("fieldvalue")) {
                dc.setData(pmap.get("fieldvalue"));
            }
            rc.addDataCapsule(dc, false);
        }
        return rc;
    }

    @Override
    public boolean reset() {
        return true;
    }

    protected int counter = 0;

    /** The settings this reader reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("fieldname", "the name of the field each record gets"),
                optional("fieldvalue", "the value of that field"));
    }
}
