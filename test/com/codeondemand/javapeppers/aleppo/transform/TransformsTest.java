package com.codeondemand.javapeppers.aleppo.transform;

import com.codeondemand.javapeppers.aleppo.common.RecordCapsule;
import com.codeondemand.javapeppers.aleppo.common.RecordProcessor;
import com.codeondemand.javapeppers.testsupport.ClasspathFile;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.crypto.Cipher;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.List;
import java.util.Properties;
import java.util.stream.IntStream;
import java.util.zip.GZIPOutputStream;

import static com.codeondemand.javapeppers.aleppo.testsupport.Readers.params;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.field;
import static com.codeondemand.javapeppers.aleppo.testsupport.Records.record;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The record transforms: each changes or adds fields and passes the record on. */
class TransformsTest {

    @TempDir
    Path dir;

    private static <T extends RecordProcessor> T configured(T t, String... params) {
        t.setProperties(new Properties());
        t.initialize(params(params));
        return t;
    }

    // ---- CaseTransform ----------------------------------------------------------

    @Test
    void caseTransformUpperCasesEveryStringField() {
        CaseTransform t = configured(new CaseTransform(), "conversion", "1");

        RecordCapsule out = t.processRecord(record("A", "abc", "B", "Def"));

        assertEquals("ABC", field(out, "A"));
        assertEquals("DEF", field(out, "B"));
    }

    @Test
    void caseTransformLowerCasesOnlyTheNamedFields() {
        CaseTransform t = configured(new CaseTransform(), "conversion", "2", "xformnames", "A:C");

        RecordCapsule out = t.processRecord(record("A", "ABC", "B", "DEF", "C", "GHI"));

        assertEquals("abc", field(out, "A"));
        assertEquals("DEF", field(out, "B"));
        assertEquals("ghi", field(out, "C"));
    }

    @Test
    void caseTransformLeavesNonStringFieldsAlone() {
        CaseTransform t = configured(new CaseTransform(), "conversion", "1");

        assertEquals(42, field(t.processRecord(record("N", 42)), "N"));
    }

    // ---- TemplateTransform ------------------------------------------------------

    @Test
    void templateTransformFillsInFieldValues() {
        try (ClasspathFile tpl = ClasspathFile.write(".txt", "Dear @NAME@, you owe @AMOUNT@.")) {
            TemplateTransform t = configured(new TemplateTransform(), "file", tpl.name(), "output_tag", "LETTER");

            RecordCapsule out = t.processRecord(record("NAME", "Ann", "AMOUNT", 12));

            // The template file is read with each line trimmed and followed by a space.
            assertEquals("Dear Ann, you owe 12. ", field(out, "LETTER"));
            assertEquals(1, out.getFieldCount(), "without append, the output is a new record");
        }
    }

    @Test
    void templateTransformCanAppendToTheInputRecord() {
        try (ClasspathFile tpl = ClasspathFile.write(".txt", "Hi @NAME@")) {
            TemplateTransform t = configured(new TemplateTransform(), "file", tpl.name(), "output_tag", "MSG", "append", "yes");

            RecordCapsule out = t.processRecord(record("NAME", "Ann"));

            assertEquals("Ann", field(out, "NAME"));
            assertEquals("Hi Ann ", field(out, "MSG"));
        }
    }

    // ---- DataValueTransform -----------------------------------------------------

    @Test
    void dataValueTransformTranslatesValuesFromATable() {
        try (ClasspathFile table = ClasspathFile.write(".txt", "STATE|CA|California\nSTATE|NY|New York\nSTATE|null|Unknown\n")) {
            DataValueTransform t = configured(new DataValueTransform(), "file", table.name(), "delimiter", "|");

            assertEquals("California", field(t.processRecord(record("STATE", "CA")), "STATE"));
            assertEquals("TX", field(t.processRecord(record("STATE", "TX")), "STATE"), "untranslated values are kept");
            assertEquals("Unknown", field(t.processRecord(record("STATE", null)), "STATE"), "a null takes the \"null\" entry");
        }
    }

    @Disabled("Bug: if the translation file isn't on the classpath, initialization throws a "
            + "NullPointerException (reading from a null stream) instead of logging an error.")
    @Test
    void dataValueTransformWithAMissingFileFailsToInitializeWithoutThrowing() {
        DataValueTransform t = new DataValueTransform();

        assertDoesNotThrow(() -> assertFalse(t.initialize(params("file", "no-such-table.txt", "delimiter", "|"))));
    }

    // ---- HashSplitGenerator -----------------------------------------------------

    @Test
    void hashSplitGeneratorAddsAStableSplitInRange() {
        HashSplitGenerator t = configured(new HashSplitGenerator(), "field", "ID", "splits", "4");

        List<Object> splits = IntStream.range(0, 50).mapToObj(i -> field(t.processRecord(record("ID", "id-" + i)), "split")).toList();

        assertTrue(splits.stream().allMatch(s -> (Integer) s >= 0 && (Integer) s < 4));
        assertTrue(splits.stream().distinct().count() > 1, "values should spread over the splits");
        assertEquals(field(t.processRecord(record("ID", "id-7")), "split"), splits.get(7), "same value, same split");
    }

    @Test
    void hashSplitGeneratorCanHashPartOfTheValue() {
        HashSplitGenerator t = configured(new HashSplitGenerator(), "field", "ID", "splits", "16", "start", "0", "end", "3");

        assertEquals(field(t.processRecord(record("ID", "abc-1")), "split"),
                field(t.processRecord(record("ID", "abc-2")), "split"), "only the first 3 characters count");
    }

    // ---- SanitizeTransform ------------------------------------------------------

    @Test
    void sanitizeReplacesAPassportNumber() {
        SanitizeTransform t = configured(new SanitizeTransform(), "field", "P", "type", "passport_number");

        Object p = field(t.processRecord(record("P", "real-passport")), "P");

        assertTrue(((String) p).matches("[1-9]{9}"), "got " + p);
    }

    @Test
    void sanitizeSamplesFromAListOfTokens() {
        SanitizeTransform t = configured(new SanitizeTransform(), "field", "C", "type", "token_sample", "values", "red|green");

        for (int i = 0; i < 20; i++) {
            assertTrue(List.of("red", "green").contains(field(t.processRecord(record("C", "secret")), "C")));
        }
    }

    @Test
    void sanitizeGeneratesAnIpAddress() {
        SanitizeTransform t = configured(new SanitizeTransform(), "field", "IP", "type", "ip_address");

        assertTrue(((String) field(t.processRecord(record("IP", "10.1.2.3")), "IP")).matches("\\d+\\.\\d+\\.\\d+\\.\\d+"));
    }

    @Test
    void sanitizeLeavesRecordsWithoutTheFieldAlone() {
        SanitizeTransform t = configured(new SanitizeTransform(), "field", "P", "type", "passport_number");

        assertEquals("x", field(t.processRecord(record("OTHER", "x")), "OTHER"));
    }

    @Disabled("Bug: min and max for dates are read as yyyy-MM-dd but the month is passed "
            + "to Calendar, which counts months from 0, so every bound is a month late "
            + "(2010-06-15 becomes 2010-07-15).")
    @Test
    void sanitizeDateRangeIsReadAsWritten() {
        SanitizeTransform t = configured(new SanitizeTransform(), "field", "D", "type", "date",
                "min", "2010-06-15", "max", "2010-06-15");

        assertEquals("2010-06-15", field(t.processRecord(record("D", "x")), "D"));
    }

    @Disabled("Bug: for integers the min parameter is parsed but never used; 0 is always "
            + "passed as the minimum.")
    @Test
    void sanitizeIntegerRespectsMin() {
        SanitizeTransform t = configured(new SanitizeTransform(), "field", "N", "type", "integer",
                "mean", "10", "stddev", "5", "min", "40", "max", "60");

        for (int i = 0; i < 50; i++) {
            int n = (Integer) field(t.processRecord(record("N", 0)), "N");
            assertTrue(n >= 40 && n <= 60, "got " + n);
        }
    }

    // ---- EncryptionTransform / DecryptionTransform --------------------------------

    private record Keys(Path publicKey, Path privateKey, KeyPair pair) {
    }

    private Keys rsaKeys() throws Exception {
        KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
        gen.initialize(2048);
        KeyPair pair = gen.generateKeyPair();
        return new Keys(Files.write(dir.resolve("public.der"), pair.getPublic().getEncoded()),
                Files.write(dir.resolve("private.der"), pair.getPrivate().getEncoded()), pair);
    }

    @Test
    void encryptionAddsAnRsaEncryptedCopyOfTheField() throws Exception {
        Keys keys = rsaKeys();
        EncryptionTransform t = configured(new EncryptionTransform(),
                "input_field", "SSN", "output_field", "SSN_ENC", "key_file", keys.publicKey().toString());

        byte[] encrypted = (byte[]) field(t.processRecord(record("SSN", "123-45-6789")), "SSN_ENC");

        Cipher c = Cipher.getInstance("RSA");
        c.init(Cipher.DECRYPT_MODE, keys.pair().getPrivate());
        assertEquals("123-45-6789", new String(c.doFinal(encrypted)));
    }

    @Test
    void decryptionRecoversWhatEncryptionProduced() throws Exception {
        Keys keys = rsaKeys();
        EncryptionTransform enc = configured(new EncryptionTransform(),
                "input_field", "SSN", "output_field", "SSN_ENC", "key_file", keys.publicKey().toString());
        DecryptionTransform dec = new DecryptionTransform();
        dec.initialize(params("input_field", "SSN_ENC", "output_field", "SSN_OUT", "key_file", keys.privateKey().toString()));

        RecordCapsule out = dec.processRecord(enc.processRecord(record("SSN", "123-45-6789")));

        assertEquals("123-45-6789", field(out, "SSN_OUT"));
    }

    @Disabled("Bug: DecryptionTransform only decrypts the first record. The decrypting code is "
            + "nested inside its \"if (!initialized)\" block, so once initialized it does nothing.")
    @Test
    void decryptionDecryptsEveryRecord() throws Exception {
        Keys keys = rsaKeys();
        EncryptionTransform enc = configured(new EncryptionTransform(),
                "input_field", "V", "output_field", "ENC", "key_file", keys.publicKey().toString());
        DecryptionTransform dec = new DecryptionTransform();
        dec.initialize(params("input_field", "ENC", "output_field", "OUT", "key_file", keys.privateKey().toString()));

        dec.processRecord(enc.processRecord(record("V", "first")));
        RecordCapsule second = dec.processRecord(enc.processRecord(record("V", "second")));

        assertEquals("second", field(second, "OUT"));
    }

    // ---- FieldDecoder -----------------------------------------------------------

    @Disabled("Bug: FieldDecoder never decodes. It relies on MiscUtil.decodeSimpleB64String, "
            + "which encodes instead of decoding; and it treats the gzipped bytes as a String "
            + "and appends its whole read buffer, which would corrupt the result anyway.")
    @Test
    void fieldDecoderUnzipsABase64GzippedField() throws IOException {
        ByteArrayOutputStream zipped = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(zipped)) {
            gz.write("the original text".getBytes(StandardCharsets.UTF_8));
        }
        String encoded = Base64.getUrlEncoder().encodeToString(zipped.toByteArray());
        FieldDecoder t = configured(new FieldDecoder(), "field", "BODY");

        assertEquals("the original text", field(t.processRecord(record("BODY", encoded)), "BODY"));
    }

    // ---- XSLTTransform ----------------------------------------------------------

    private static final String GREETING_XSL = """
            <xsl:stylesheet version="2.0" xmlns:xsl="http://www.w3.org/1999/XSL/Transform">
              <xsl:output method="text"/>
              <xsl:template match="/person">Hello <xsl:value-of select="name"/></xsl:template>
            </xsl:stylesheet>
            """;

    @Test
    void xsltTransformAddsTheResultOfTransformingAnXmlField() {
        try (ClasspathFile xsl = ClasspathFile.write(".xsl", GREETING_XSL)) {
            XSLTTransform t = configured(new XSLTTransform(), "file", xsl.name());

            RecordCapsule out = t.processRecord(record("DOC", "<person><name>Ann</name></person>"));

            assertEquals("Hello Ann", field(out, "xform"));
        }
    }

    @Test
    void xsltTransformReplacesTheNamedFields() {
        try (ClasspathFile xsl = ClasspathFile.write(".xsl", GREETING_XSL)) {
            XSLTTransform t = configured(new XSLTTransform(), "file", xsl.name(), "xformnames", "DOC");

            RecordCapsule out = t.processRecord(record("ID", "1", "DOC", "<person><name>Ann</name></person>"));

            assertEquals("Hello Ann", field(out, "DOC"));
            assertEquals("1", field(out, "ID"));
        }
    }

    @Test
    void xsltTransformCanSplitTheResultIntoFields() {
        String xsl = """
                <xsl:stylesheet version="2.0" xmlns:xsl="http://www.w3.org/1999/XSL/Transform">
                  <xsl:output method="text"/>
                  <xsl:template match="/person">NAME|<xsl:value-of select="name"/>|AGE|<xsl:value-of select="age"/></xsl:template>
                </xsl:stylesheet>
                """;
        try (ClasspathFile file = ClasspathFile.write(".xsl", xsl)) {
            XSLTTransform t = configured(new XSLTTransform(), "file", file.name(), "tokenize", "true");

            RecordCapsule out = t.processRecord(record("DOC", "<person><name>Ann</name><age>30</age></person>"));

            assertEquals("Ann", field(out, "NAME"));
            assertEquals("30", field(out, "AGE"));
        }
    }
}
