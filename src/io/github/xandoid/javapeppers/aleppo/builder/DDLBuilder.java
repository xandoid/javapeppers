package io.github.xandoid.javapeppers.aleppo.builder;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.logging.log4j.LogManager;

/**
 * The DDLBuilder class converts the information contained in the meta-data of
 * the DataCapsules into a specification that can be used to create a table for
 * loading the output data stream. The DDL specification will need to be edited
 * or converted in some other fashion to provide the desired name for the schema
 * and table to be used. This can be also done at the time of instantiating this
 * builder.
 *
 * @author gfa
 */
public class DDLBuilder extends NullBuilder {

    private String table = AleppoConstants.ALEPPO_DB_TABLE_KEY;
    private String schema = AleppoConstants.ALEPPO_DB_SCHEMA_KEY;

    public DDLBuilder() {
    }

    /**
     * Instantiates a DDLBuilder providing the names of the SCHEMA and TABLE to
     * be output in the DDL file.
     *
     * @param schema The name of the target schema.
     * @param table  The name of the target table.
     */
    public DDLBuilder(String schema, String table) {
        this.schema = schema;
        this.table = table;
    }

    /**
     * Reads the schema and table settings: the names the DDL gives the table.
     * Without them, the names stay as they are (as given to the constructor, if
     * any).
     */
    public boolean doInitialization() {
        boolean retval = true;
        if (pmap.containsKey(AleppoConstants.ALEPPO_DB_SCHEMA_KEY) && pmap.containsKey(AleppoConstants.ALEPPO_DB_TABLE_KEY)) {
            table = (String) pmap.get(AleppoConstants.ALEPPO_DB_TABLE_KEY);
            schema = (String) pmap.get(AleppoConstants.ALEPPO_DB_SCHEMA_KEY);
        } else {
            logger.debug("No 'schema' and/or 'table' attributes provided in the)" + " configuration file.");
        }
        return retval;
    }

    /**
     * This builds the entire DDL document using the data in the RecordCapsule
     * and its DataCapsule children.
     *
     * @param rc The RecordCapsule containing the data structure information.
     * @return the DDL document as one String.
     */
    public Object buildRecord(RecordCapsule rc) {
        String retval = null;
        if (rc != null && rc.getFieldCount() > 0) {
            StringBuilder sb = new StringBuilder();
            sb.append(buildStart());
            colnum = 0;
            for (int i = 0; i < rc.getFieldCount(); i++) {
                DataCapsule dc = rc.getField(i);
                if (dc != null) {

                    boolean isNullable = !rc.isKey(dc.getName());
                    if (dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY) != null && dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY) != null) {
                        sb.append(addColumn(dc.getName(), dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY).toString(),
                                Integer.parseInt((dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY).toString())), isNullable));
                        // Count only columns actually written, so a skipped field
                        // can't leave a leading comma.
                        colnum++;
                    }
                }
            }
            sb.append(buildEnd());
            if (sb.length() > 0) {
                retval = sb.toString();
            }
        }
        // Output the result to the log.
        logger.debug("DDL built: \n" + retval);

        return retval;
    }


    private String addColumn(String name, String type, int len, boolean nullable) {
        StringBuilder sb = new StringBuilder();
        if (colnum > 0) {
            sb.append(",");
        }
        sb.append("\n\t" + name + "\t");
        if (type.equalsIgnoreCase("CHAR")) {
            sb.append("CHAR(" + len + ")\t");
        } else if (type.equalsIgnoreCase("VARCHAR")) {
            sb.append("VARCHAR(" + len + ")\t");
        } else if (type.equalsIgnoreCase("DECIMAL")) {
            sb.append("DECIMAL(10,2)\t");
        } else {
            sb.append(type + "\t");
        }
        if (!nullable) {
            sb.append(" NOT NULL");
        }
        return sb.toString();
    }

    private static String buildEnd() {
        return "\n);\n";
    }

    private String buildStart() {

        return ("--DROP TABLE " + schema + "." + table + ";\n") +
                "CREATE TABLE " + schema + "." + table + "("
                ;

    }

    // Class specific log4j logger
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("DDLBuilder");

    private int colnum = 0;

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("schema", "the schema of the table to create"),
                optional("table", "the name of the table to create"));
    }
}
