package io.github.xandoid.javapeppers.aleppo.common;

/**
 * Names used across the Aleppo framework: the elements and attributes of a
 * dataflow config, and the metadata keys of DataCapsules.
 */
public final class AleppoConstants {

    private AleppoConstants() {
    }

    // The metadata keys of DataCapsules (see DataCapsule.getMetaData).

    /** The field's type, a java.sql.Types code (an Integer). */
    public static final String ALEPPO_DC_MDATA_SQL_TYPE_KEY = "type";
    /** The field's type as a name, such as VARCHAR or the name in a format file. */
    public static final String ALEPPO_DC_MDATA_TYPE_NAME_KEY = "typeName";
    /** The field's length (an Integer). */
    public static final String ALEPPO_DC_MDATA_LENGTH_KEY = "length";
    /** The number of digits after the decimal point (an Integer), from a database column. */
    public static final String ALEPPO_DC_MDATA_SCALE_KEY = "scale";
    /** Whether the field is part of the record's key (a Boolean). */
    public static final String ALEPPO_DC_MDATA_ISKEY_KEY = "isKey";
    /** The field's position in its record, counting from 1 (an Integer). */
    public static final String ALEPPO_DC_MDATA_POSITION_KEY = "position";
    /** A label to show for the field instead of its name. */
    public static final String ALEPPO_DC_MDATA_DISPLAY_NAME_KEY = "display_name";
    /** Properties attached to the field. */
    public static final String ALEPPO_DC_MDATA_PROPERTIES_KEY = "properties";

    // Specify some default constants for looking up and fetching things.
    public static final String ALEPPO_DELIMITER_KEY = "delimiter";
    public static final String ALEPPO_DB_SCHEMA_KEY = "schema";
    public static final String ALEPPO_DB_TABLE_KEY = "table";
    public static final String ALEPPO_CLASS_RUNNABLE_KEY = "runnable";

    public static final String ALEPPO_FILTER_PCT_KEY = "pct";

    // Strings related to transform processors.
    public static final String ALEPPO_TRANSFORM_CONVERSION_KEY = "conversion";
    public static final String ALEPPO_TRANSFORM_XFORMNAMES_KEY = "xformnames";

    // Specify some default values
    public static final String ALEPPO_DELIMITER_DEFAULT = "|";

    // Specify the tags in an aleppo configuration file
    public static final String ALEPPO_CONFIG_DATAFLOW_TAG = "dataflow";
    public static final String ALEPPO_CONFIG_CONNECTOR_TAG = "connector";
    public static final String ALEPPO_CONFIG_AGGREGATOR_TAG = "aggregator";
    public static final String ALEPPO_CONFIG_CONCENTRATOR_TAG = "concentrator";
    public static final String ALEPPO_CONFIG_OBSERVERS_TAG = "observers";
    public static final String ALEPPO_CONFIG_SOURCE_TAG = "source";
    public static final String ALEPPO_CONFIG_DESTINATION_TAG = "destination";
    public static final String ALEPPO_CONFIG_PROCESS_TAG = "process";
    public static final String ALEPPO_CONFIG_ACTION_TAG = "action";
    public static final String ALEPPO_CONFIG_RECORD_TAG = "record";
    public static final String ALEPPO_CONFIG_FIELD_TAG = "field";
    public static final String ALEPPO_CONFIG_FILTER_TAG = "filter";
    public static final String ALEPPO_CONFIG_MONITOR_TAG = "monitor";
    public static final String ALEPPO_CONFIG_TRANSFORM_TAG = "transform";
    public static final String ALEPPO_CONFIG_READER_TAG = "reader";
    public static final String ALEPPO_CONFIG_PARSER_TAG = "parser";
    public static final String ALEPPO_CONFIG_BUILDER_TAG = "builder";
    public static final String ALEPPO_CONFIG_WRITER_TAG = "writer";


    // Specify specific parameter names for configuration
    public static final String ALEPPO_CONFIG_CONNECTOR_PARAM_DOHEADER = "doheader";
    public static final String ALEPPO_CONFIG_ALL_PARAM_MAXROWS = "maxrows";
    public static final String ALEPPO_CONFIG_ALL_PARAM_MINROWS = "minrows";
    public static final String ALEPPO_CONFIG_ALL_PARAM_CLASS = "class";
    public static final String ALEPPO_CONFIG_ALL_PARAM_FILE = "file";
    public static final String ALEPPO_CONFIG_ALL_PARAM_NAME = "name";
    public static final String ALEPPO_CONFIG_ALL_PARAM_ISKEY = "iskey";
    public static final String ALEPPO_CONFIG_ALL_PARAM_RECORD = "record";
    public static final String ALEPPO_CONFIG_ALL_PARAM_FIELD = "field";
    public static final String ALEPPO_CONFIG_ALL_PARAM_TYPE = "type";
    public static final String ALEPPO_CONFIG_ALL_PARAM_TOKENIZE = "tokenize";

}
