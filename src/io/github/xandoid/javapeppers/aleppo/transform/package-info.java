/**
 * The transform package provides process steps that change records, and
 * RecordTransform, the base class every transform extends. The transforms
 * provided include:
 * <ul>
 * <li>XSLT transformation (XSLTTransform)</li>
 * <li>case conversion of fields (CaseTransform)</li>
 * <li>replacing field values with generated data, to anonymize them
 * (SanitizeTransform)</li>
 * <li>translating values with a lookup table (DataValueTransform)</li>
 * <li>filling in a template from a record's fields (TemplateTransform)</li>
 * <li>encryption and decryption of fields (EncryptionTransform,
 * DecryptionTransform)</li>
 * </ul>
 * A transform is named in a dataflow config by a transform element in the
 * process element, with its class and the settings it takes as attributes.
 * The transform reads them from its pmap (a TreeMap keyed by setting name):
 * <pre>
 * &lt;dataflow&gt;
 *     ... (source of data flow)
 *     &lt;process&gt;
 *         &lt;transform class="io.github.xandoid.javapeppers.aleppo.transform.XXXX"
 *                    param1="yyyyy" param2="zzzz"/&gt;
 *     &lt;/process&gt;
 *     ... (destination of data flow)
 * &lt;/dataflow&gt;
 * </pre>
 */
package io.github.xandoid.javapeppers.aleppo.transform;