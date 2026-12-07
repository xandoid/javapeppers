/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.reader;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

/**
 * The NullSourceReader provides simple functionality if you have a generic data
 * that does not depend on a source.  If you provide parameters in the configuration
 * file for 'fieldvalue' and 'fieldname', each RecordCapsule generated will contain
 * a DataCapsule with the value of 'fieldname' containing data specified by
 * 'fieldvalue'.  This information can then be used by downstream RecordProcessors.
 * <p>
 * Each RecordCapsule emitted by this reader will be named record_x where 'x' starts
 * at zero and increments by one for each record emitted.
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
