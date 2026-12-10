package io.github.xandoid.javapeppers.aleppo.builder;

import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.FieldSpecification;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

import java.util.ArrayList;

/**
 * This class converts a RecordCapsule into a fixed format record using the
 * meta-data specified in the DataCapsule.
 *
 * @author gfa
 */
public class FixedFormatBuilder extends NullBuilder {

    public FixedFormatBuilder(String eol) {
        this.eol = eol;
    }

    public boolean addField(FieldSpecification field) {
        fields.add(field);
        return true;
    }

    private boolean buildFields(RecordCapsule r) {
        boolean retval = false;
        if (r != null && r.getFieldCount() > 0) {
            int start = 1;
            for (int i = 0; i < r.getFieldCount(); i++) {
                DataCapsule dc = r.getField(i);
                int length = lengthOf(dc);
                int type = java.sql.Types.VARCHAR;
                if (dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_SQL_TYPE_KEY) != null) {
                    type = MiscUtil.getSQLType(dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_SQL_TYPE_KEY).toString());
                }
                FieldSpecification fs = new FieldSpecification(start, length, type);
                fs.setName(dc.getName());
                fs.setField_num(i);
                addField(fs);
                // (start used to stay 0 for every field.)
                start += length;
            }
            retval = true;
        }
        return retval;
    }

    /** The width a field is given when its length isn't known. */
    public static final int DEFAULT_LENGTH = 10;

    /**
     * A field's width: its length metadata if that is a whole number of 1 or
     * more, otherwise {@link #DEFAULT_LENGTH}. (A delimited parser records -1
     * for a field without a length, which used to make this builder throw.)
     * SpecificationBuilder uses the same rule, so its format file describes
     * what this builder writes.
     */
    static int lengthOf(DataCapsule dc) {
        Object length = dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY);
        if (length != null) {
            try {
                int n = Integer.parseInt(length.toString().trim());
                if (n >= 1) {
                    return n;
                }
            } catch (NumberFormatException e) {
                // Not a number: use the default.
            }
        }
        return DEFAULT_LENGTH;
    }

    public Object buildRecord(RecordCapsule r) {

        if (!initialized) {
            initialized = buildFields(r);
        }
        String retval = null;
        StringBuilder sb = new StringBuilder();

        int idx = 0;
        while (idx < r.getFieldCount()) {
            DataCapsule foo = r.getField(idx);
            FieldSpecification fs = fields.get(idx++);
            // A null value is written as blanks.
            String temp = foo.getData() == null ? "" : foo.getData().toString();
            if (temp.length() > fs.getLength()) {
                temp = temp.substring(0, fs.getLength());
            } else {
                while (temp.length() < fs.getLength()) {
                    temp = temp + " ";
                }
            }
            sb.append(temp);
        }
        sb.append(eol);
        retval = sb.toString();
        logger.debug("Record built: " + retval);
        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("FixedFormatBuilder");

    private boolean initialized = false;
    private String eol = "";
    private ArrayList<FieldSpecification> fields = new ArrayList<>();

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("eol", "the line ending written after each record"));
    }
}
