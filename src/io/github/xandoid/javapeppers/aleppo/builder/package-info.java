/**
 * The builder package separates formatting a dataflow's output from writing
 * it: a builder turns each record into what its destination's writer writes.
 * <p>
 * The builders provided include:
 * <ul>
 * <li>delimited text (DelimiterBuilder) and CSV with RFC 4180 quoting
 * (CsvBuilder)</li>
 * <li>fixed-width records (FixedFormatBuilder)</li>
 * <li>XML (XMLBuilder), JSON (JSONBuilder) and JSON Lines
 * (JsonLinesBuilder)</li>
 * <li>a table definition for the data: SQL DDL (DDLBuilder) or Hive
 * (HiveTableDefinitionBuilder)</li>
 * <li>a format file describing the record's fields (SpecificationBuilder)</li>
 * <li>NullBuilder, which passes each record to the writer unchanged</li>
 * </ul>
 *
 * @author Gary Anderson
 */
package io.github.xandoid.javapeppers.aleppo.builder;