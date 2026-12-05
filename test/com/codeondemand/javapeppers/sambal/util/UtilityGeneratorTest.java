package com.codeondemand.javapeppers.sambal.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.stream.IntStream;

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
}
