package com.codeondemand.javapeppers.sambal.fields;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TokenField and its subclasses generate test data values of a given kind. */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class TokenFieldsTest {

    private static TokenField token(int type) {
        TokenField t = new TokenField("F");
        assertTrue(t.initialize(type));
        return t;
    }

    // ---- TokenField -------------------------------------------------------------------

    @Test
    void rejectsUnknownTypes() {
        assertFalse(new TokenField("F").initialize(0));
        assertFalse(new TokenField("F").initialize(99));
    }

    @Test
    void reportsWhetherItIsNumeric() {
        assertTrue(token(TokenField.IDENTITY_TOKEN).isNumeric());
        assertFalse(token(TokenField.LITERAL_TOKEN).isNumeric());
    }

    @Test
    void alphaNumericTokensHaveTheirLength() {
        TokenField t = new TokenField("F");
        t.initialize(TokenField.ALPHA_NUMERIC_TOKEN, 6);

        assertTrue(t.getNextValue().matches("[A-Za-z0-9]{6}"));
    }

    @Test
    void numericTokensUseTheirSeparators() {
        TokenField t = new TokenField("F");
        t.initialize(TokenField.NUMERIC_TOKEN, 4, 2, ".", ",");

        assertTrue(t.getNextValue().matches("[1-9]\\.\\d{3},\\d{2}"));
    }

    @Test
    void identityTokensCountUpWithZeroPadding() {
        TokenField t = new TokenField("F");
        t.initialize(TokenField.IDENTITY_TOKEN, 5);
        t.setIdentityValue(41);

        assertEquals(List.of("00042", "00043"), List.of(t.getNextValue(), t.getNextValue()));
    }

    @Test
    void literalAndListTokens() {
        TokenField literal = token(TokenField.LITERAL_TOKEN);
        literal.setLiteralValue("fixed");
        TokenField list = token(TokenField.LIST_TOKEN);
        list.setList(new ArrayList<>(List.of("red", "green")));

        assertEquals("fixed", literal.getNextValue());
        for (int i = 0; i < 20; i++) {
            assertTrue(List.of("red", "green").contains(list.getNextValue()));
        }
    }

    @Test
    void nationalIdTokensUseTheCountry() {
        TokenField t = token(TokenField.NAT_ID_TOKEN);

        assertTrue(t.getNextValue().matches("\\d{3}-\\d{2}-\\d{4}"), "US by default");
        assertTrue(t.setCountry("uk"));
        assertTrue(t.getNextValue().matches("[DFIQUV][A-Z][1-9]{6}[ABCD]"));
        assertFalse(t.setCountry("fr"));
    }

    @Test
    void dateTokensFallInTheirRange() {
        TokenField t = token(TokenField.DATE_TOKEN);
        t.setMinDate(2020, 0, 1); // months count from 0, as in Calendar
        t.setMaxDate(2020, 11, 31);

        for (int i = 0; i < 20; i++) {
            assertTrue(t.getNextValue().startsWith("2020-"));
        }
    }

    @Test
    void ipAndTimestampTokensProduceValues() {
        assertTrue(token(TokenField.IP_TOKEN).getNextValue().matches("\\d{1,3}(\\.\\d{1,3}){3}"));
        assertNotNull(token(TokenField.TIMESTAMP_TOKEN).getNextValue());
    }

    @Disabled("Bug: SHA-256 tokens only generate a value while a static digest field is "
            + "still null, so the first SHA-256 token ever used gets one value and then "
            + "repeats it, and any other SHA-256 token gets null.")
    @Test
    void sha256TokensProduceAFreshValueEveryTime() {
        TokenField first = token(TokenField.SHA256_TOKEN);
        TokenField second = token(TokenField.SHA256_TOKEN);

        String a = first.getNextValue();
        String b = first.getNextValue();

        assertTrue(a != null && a.matches("[0-9a-f]{64}"), a);
        assertNotEquals(a, b);
        assertNotNull(second.getNextValue());
    }

    @Disabled("Bug: ALPHA_TOKEN is an accepted type but has no generator, so it always "
            + "produces null.")
    @Test
    void alphaTokensProduceLetters() {
        TokenField t = new TokenField("F");
        t.initialize(TokenField.ALPHA_TOKEN, 6);

        String v = t.getNextValue();
        assertTrue(v != null && v.matches("[A-Za-z]{6}"), v);
    }

    // ---- CategoryToken ----------------------------------------------------------------

    private static Map<String, Integer> counts(CategoryToken t, int n) {
        Map<String, Integer> counts = new HashMap<>();
        IntStream.range(0, n).forEach(i -> counts.merge(String.valueOf(t.getNextValue()), 1, Integer::sum));
        return counts;
    }

    @Test
    void categoryTokensSampleByWeight() {
        CategoryToken t = new CategoryToken("C");
        t.initialize(TokenField.CATEGORY_TOKEN, new String[]{"a:3", "b:1"});

        Map<String, Integer> counts = counts(t, 20_000);

        assertEquals(java.util.Set.of("a", "b"), counts.keySet());
        assertEquals(0.75, counts.get("a") / 20_000.0, 0.03);
    }

    @Disabled("Bug: when the weights add up to more than 1000 they are scaled down with "
            + "truncation, so small categories vanish and the unfilled slots produce null "
            + "(here b never appears and some values are null).")
    @Test
    void categoryTokensWithLargeWeightsKeepEveryCategory() {
        CategoryToken t = new CategoryToken("C");
        t.initialize(TokenField.CATEGORY_TOKEN, new String[]{"a:1005", "b:15"});

        Map<String, Integer> counts = counts(t, 20_000);

        assertFalse(counts.containsKey("null"), "null values: " + counts.get("null"));
        assertTrue(counts.containsKey("b"), counts.toString());
    }

    // ---- DistributionToken ------------------------------------------------------------

    @Test
    void distributionTokensDrawFromTheirRange() {
        DistributionToken ints = new DistributionToken("I");
        ints.initialize(TokenField.GAUSSIAN_INT_TOKEN, 50, 10, false, 0, 0, 100);
        DistributionToken dbls = new DistributionToken("D");
        dbls.initialize(TokenField.GAUSSIAN_DBL_TOKEN, 5, 1, false, 0, 0, 10);

        for (int i = 0; i < 50; i++) {
            int n = Integer.parseInt(ints.getNextValue());
            double d = Double.parseDouble(dbls.getNextValue());
            assertTrue(n >= 0 && n <= 100, "int " + n);
            assertTrue(d >= 0 && d <= 10, "double " + d);
        }
        assertTrue(ints.isNumeric());
    }
}
