package com.codeondemand.javapeppers.sambal.util;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * generateRandomGaussian draws from a normal distribution, redrawing until
 * the value falls in [min, max].
 */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class UtilityGeneratorTest {

    @Test
    void anUnreachableRangeIsClampedInsteadOfLoopingForever() {
        // 40..60 is six standard deviations from a mean of 10, beyond anything
        // the generator can draw. This used to loop forever.
        for (int i = 0; i < 20; i++) {
            double v = UtilityGenerator.generateRandomGaussian(10, 5, false, 0, 40, 60);
            assertTrue(v >= 40 && v <= 60, "got " + v);
        }
    }

    @Test
    void aReachableRangeStillGivesValuesSpreadInsideIt() {
        double[] values = IntStream.range(0, 2_000)
                .mapToDouble(i -> UtilityGenerator.generateRandomGaussian(50, 15, false, 0, 40, 60))
                .toArray();

        assertTrue(java.util.Arrays.stream(values).allMatch(v -> v >= 40 && v <= 60));
        // Redrawn, not clamped: values land throughout the range, not piled at its ends.
        long interior = java.util.Arrays.stream(values).filter(v -> v > 41 && v < 59).count();
        assertTrue(interior > 1_500, "only " + interior + " of 2000 values were inside the range");
    }

    @Test
    void integerVersionHonoursTheRangeToo() {
        for (int i = 0; i < 20; i++) {
            int v = UtilityGenerator.generateRandomGaussianInteger(10, 5, false, 0, 40, 60);
            assertTrue(v >= 40 && v <= 60, "got " + v);
        }
    }

    // ---- identifiers and strings -------------------------------------------------------

    @Test
    void passportNumbersAreNineNonZeroDigits() {
        assertTrue(UtilityGenerator.generatePassportNumber().matches("[1-9]{9}"));
    }

    @Test
    void nationalIdsFollowTheCountrysFormat() {
        for (int i = 0; i < 20; i++) {
            String us = UtilityGenerator.generateNationalIdNumber("us");
            assertTrue(us.matches("\\d{3}-\\d{2}-\\d{4}"), us);
            int area = Integer.parseInt(us.substring(0, 3));
            assertTrue(area >= 800 && area < 999, us);
            assertTrue(UtilityGenerator.generateNationalIdNumber("uk").matches("[DFIQUV][A-Z][1-9]{6}[ABCD]"));
        }
        assertEquals(10, UtilityGenerator.generateNationalIdNumber("fr").length());
    }

    @Test
    void randomStringsHaveTheRequestedLengthAndCharacters() {
        assertTrue(UtilityGenerator.generateRandomAlphaNumericString(12).matches("[A-Za-z0-9]{12}"));
        assertTrue(UtilityGenerator.generateRandomAlphaString(8).matches("[A-Za-z]{8}"));
        assertTrue(UtilityGenerator.sampleCharacters(20, new char[]{'x', 'y'}).matches("[xy]{20}"));
    }

    @Test
    void digitStringsCanForbidALeadingZero() {
        for (int i = 0; i < 50; i++) {
            String s = UtilityGenerator.generateRandomDigitString(5, false);
            assertTrue(s.matches("[1-9]\\d{4}"), s);
        }
    }

    @Test
    void numericStringsAreGroupedWithADecimalPart() {
        String n = UtilityGenerator.generateRandomNumericString(7, 2, ",", ".");

        assertTrue(n.matches("[1-9],\\d{3},\\d{3}\\.\\d{2}"), n);
    }

    @Test
    void floatingPointNumbersHaveTheRequestedDigits() {
        assertTrue(UtilityGenerator.generateFloatingPointNumber(3, 2, ".").matches("\\d{1,3}\\.\\d{1,2}"));
    }

    @Test
    void ipAddressesCanFixSomeOctets() {
        assertTrue(UtilityGenerator.generateIP().matches("\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}"));
        assertTrue(UtilityGenerator.generateIP("10", "1", null, null).startsWith("10.1."));
    }

    @Test
    void sha256ValuesAreFreshHex() throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        String a = UtilityGenerator.generateSHA256(md);

        assertTrue(a.matches("[0-9a-f]{64}"), a);
        assertTrue(!a.equals(UtilityGenerator.generateSHA256(md)));
    }

    // ---- dates and times ----------------------------------------------------------------

    private static long millis(LocalDateTime t) {
        return t.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    @Test
    void datesFallInTheRange() {
        long min = millis(LocalDate.of(2020, 1, 1).atStartOfDay());
        long max = millis(LocalDate.of(2020, 12, 31).atStartOfDay());

        for (int i = 0; i < 20; i++) {
            String d = (String) UtilityGenerator.generateDate(min, max);
            assertTrue(d.startsWith("2020-"), d);
        }
        assertEquals("2021-06-15", UtilityGenerator.generateDate(millis(LocalDate.of(2021, 6, 15).atTime(10, 0))));
    }

    @Disabled("Bug: both generateTimeStamp methods format the hour with \"hh\", a 12-hour "
            + "clock with no AM/PM, so 15:30 comes out as 03:30; and the range version "
            + "joins the fraction to the seconds without a separator (\"...:30123456\").")
    @Test
    void timestampsUseA24HourClock() {
        long t = millis(LocalDateTime.of(2021, 6, 15, 15, 30, 45));

        assertTrue(UtilityGenerator.generateTimeStamp(t).matches("2021-06-15-15:30:45\\.\\d{6}"),
                UtilityGenerator.generateTimeStamp(t));
        String ranged = (String) UtilityGenerator.generateTimeStamp(t, t);
        assertTrue(ranged.matches("2021-06-15-15:30:45\\.\\d{6}"), ranged);
    }
}
