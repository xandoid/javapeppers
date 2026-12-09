package io.github.xandoid.javapeppers.aleppo.builder;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.AleppoConstants;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

/**
 * Builds a Hive table definition (a CREATE TABLE statement for an .hql file)
 * from the metadata of a record's fields: each field becomes a column. The
 * table's schema and name come from the record's SCHEMA and TABLE_NAME fields,
 * or from the constructor, and the record's ddl_output_file_name field is set
 * to the name of the file to write it to.
 * <p>
 * Settings: dbname and dbout (%property% in them is filled in from the
 * properties), delim (PIPE, COMMA or TAB), format and partition.
 *
 * @author gfa
 */
public class HiveTableDefinitionBuilder extends NullBuilder {

    private String table = AleppoConstants.ALEPPO_DB_TABLE_KEY;
    private String schema = AleppoConstants.ALEPPO_DB_SCHEMA_KEY;
    private String delim = "";
    private String format = "";
    private String partition = null;
    private String dbname = "";
    private String dbout = "";

    public HiveTableDefinitionBuilder() {
    }

    /**
     * Creates a builder for the given schema and table.
     *
     * @param schema The name of the target schema.
     * @param table  The name of the target table.
     */
    public HiveTableDefinitionBuilder(String schema, String table) {
        this.schema = schema;
        this.table = table;
    }

    /**
     * Reads the dbname and dbout settings; %property% in them is filled in from
     * the properties.
     */
    public boolean doInitialization(RecordCapsule rc) {
        boolean retval = true;
        if (pmap.containsKey("dbname")) {
            dbname = (String) pmap.get("dbname");
            dbname = MiscUtil.mapString(props, dbname, "%");
        }

        if (pmap.containsKey("dbout")) {
            dbout = (String) pmap.get("dbout");
            dbout = MiscUtil.mapString(props, dbout, "%");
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
        if (!initialized) {
            initialized = doInitialization(rc);
        }
        if (rc.checkField("SCHEMA") && rc.checkField("TABLE_NAME")) {
            schema = rc.getField("SCHEMA").getData().toString();
            table = rc.getField("TABLE_NAME").getData().toString();
        }
        if (pmap.containsKey("delim")) {
            delim = (String) pmap.get("delim");
            if (delim.equals("PIPE")) {
                delim = "|";
            }
            if (delim.equals("COMMA")) {
                delim = ",";
            }
            if (delim.equals("TAB")) {
                delim = "\\t";
            }
        }

        if (rc.checkField("ddl_output_file_name")) {
            rc.getField("ddl_output_file_name").setData(new String(rc.getField("SCHEMA").getData().toString().toLowerCase() + "_" + rc.getField("TABLE_NAME").getData().toString().toLowerCase() + "_definition.hql"));
        } else {
            DataCapsule dc = new DataCapsule("ddl_output_file_name", new String(rc.getField("SCHEMA").getData().toString().toLowerCase() + "_" + rc.getField("TABLE_NAME").getData().toString().toLowerCase() + ".hql"));
            rc.addDataCapsule(dc, false);
        }

        if (pmap.containsKey("format")) {
            format = (String) pmap.get("format");
        }
        if (pmap.containsKey("partition")) {
            partition = (String) pmap.get("partition");
        }

        String retval = null;
        RecordCapsule fc = (RecordCapsule) rc.getField("Field_data");
        if (fc != null && fc.getFieldCount() > 0) {
            StringBuilder sb = new StringBuilder();
            sb.append(buildStart());
            colnum = 0;
            for (int i = 0; i < fc.getFieldCount(); i++) {
                DataCapsule dc = fc.getField(i);
                if (dc != null) {

                    boolean isNullable = !fc.isKey(dc.getName());
                    if (dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY) != null && dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY) != null) {
                        sb.append(addColumn(dc.getName(), xlate(dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_TYPE_NAME_KEY).toString(), dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY).toString(), dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_SCALE_KEY).toString()),
                                Integer.parseInt((dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_LENGTH_KEY).toString())), Integer.parseInt((dc.getMetaData(AleppoConstants.ALEPPO_DC_MDATA_SCALE_KEY).toString())), isNullable));
                    }
                }
                colnum++;
            }
            sb.append(buildEnd());
            if (sb.length() > 0) {
                retval = sb.toString().toLowerCase();
            }
        }
        // Output the result to the log.
        logger.debug("DDL built: \n" + retval);

        rc.addDataCapsule(new DataCapsule("table_def", retval), false);
        return rc;
    }

    private String addColumn(String name, String type, int len, int scale, boolean nullable) {
        StringBuilder sb = new StringBuilder();
        if (colnum > 0) {
            sb.append(",");
        }
        String newname = mapFieldName(name);
        sb.append("\n     `" + newname + "` ");
        if (type.equalsIgnoreCase("CHAR")) {
            sb.append("CHAR(" + len + ") ");
        } else if (type.equalsIgnoreCase("VARCHAR")) {
            sb.append("VARCHAR(" + len + ") ");
        } else if (type.equalsIgnoreCase("DECIMAL")) {
            sb.append("DECIMAL(" + len + "," + scale + ") ");
        } else {
            sb.append(type + " ");
        }
        if (!nullable) {
            sb.append(" NOT NULL");
        }
        return sb.toString();
    }

    private String buildEnd() {
        String retval = ")\n";
        if (partition != null) {
            retval = retval + "PARTITIONED BY (" + partition + ")\n";
        }
        retval = retval + " ROW FORMAT " + format + " FIELDS TERMINATED BY '" + delim + "\' STORED AS TEXTFILE;\n";
        return retval;
    }

    private static String xlate(String temp, String field_len, String field_scale) {
        String retval = temp;
        if (temp.equalsIgnoreCase("VARCHAR2")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("NVARCHAR2")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("DATE")) {
            retval = "TIMESTAMP";
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("NCHAR")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("CLOB")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("NCLOB")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("ROWID")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("ROWID")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("sys.xmltype")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("xmltype")) {
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("LONG")) {
            retval = "BIGINT";
        }
        if (temp.equalsIgnoreCase("LONG RAW")) {
            retval = "STRING";
        }

        if (temp.equalsIgnoreCase("DATETIME")) {
            retval = "TIMESTAMP";
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("RAW")) {
            retval = "BINARY";
        }
        if (temp.equalsIgnoreCase("BLOB")) {
            retval = "STRING";
        }
        if (temp.toUpperCase().startsWith("TIMESTAMP")) {
            retval = "TIMESTAMP";
            retval = "STRING";
        }
        if (temp.equalsIgnoreCase("NUMBER")) {
            int scale = Integer.parseInt(field_scale);
            int length = Integer.parseInt(field_len);
            if (scale < 1) {
                if (length > 10 && length < 19) {
                    retval = "BIGINT";
                } else {
                    retval = "INT";
                }
            } else {
                retval = "DECIMAL";
            }
        }
        return retval;
    }

    private String mapFieldName(String name) {
        String foo = name;
        foo = foo.replace("$", "_dlr_");
        foo = foo.replace("*", "_astk_");
        foo = foo.replace("(", "_op_");
        foo = foo.replace(")", "_cp_");
        return foo;
    }

    private String mapTableName(String name) {
        String foo = name;
        foo = foo.replace("$", "_dlr_");
        foo = foo.replace("*", "_astk_");
        foo = foo.replace("(", "_op_");
        foo = foo.replace(")", "_cp_");
        return foo;
    }

    private String buildStart() {

        String tblname = "t_" + dbout + "_" + schema + "_e_" + table;



        return ("use " + dbout + ";\n") + "--DROP TABLE IF EXISTS " + mapTableName(tblname) + ";\n" + "CREATE EXTERNAL TABLE IF NOT EXISTS " + mapTableName(tblname) + "( \n\tingest_id string, \n\trid_orig string, \n\tingest_ts string,";

    }

    // Class specific log4j logger
    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("HiveTableDefinitionBuilder");

    private int colnum = 0;
    private boolean initialized = false;

    /** The settings this builder reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("dbname", "the Hive database; %property% is filled in"),
                optional("dbout", "the output database; %property% is filled in"),
                optional("delim", "the field separator (PIPE for |)"),
                optional("format", "the table's storage format"),
                optional("partition", "the partition column"));
    }
}
