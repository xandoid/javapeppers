/**
 * The writer package writes the records at the end of a dataflow, each as its
 * builder formatted it, to a destination target. The writers provided write
 * to:
 * <ul>
 * <li>standard output (StdDestinationWriter) and the log
 * (LogRecordWriter)</li>
 * <li>files: one file (FileRecordWriter), records spread across several files
 * (SplitFileWriter), gzipped (GZIPDataFileWriter), or a PDF (PDFWriter)</li>
 * <li>a database table (DBRecordWriter)</li>
 * <li>an HTTP endpoint (HttpWriter)</li>
 * <li>messaging: JMS topics (JMSTopicWriter), MQTT brokers (MqttWriter,
 * MqttMuxWriter) and Kafka (KafkaWriter)</li>
 * <li>mail messages (MailWriter)</li>
 * <li>a UI component (UIRecordWriter)</li>
 * <li>the bit bucket (NullWriter)</li>
 * </ul>
 *
 * @author Gary Anderson
 */
package io.github.xandoid.javapeppers.aleppo.writer;