package io.github.xandoid.javapeppers.sambal.fields;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.StringTokenizer;

/**
 * Samples one of a set of categories, each with a weight, given as
 * "name:weight" strings (for example "red:3" and "blue:1" give red three
 * times as often as blue).
 */
public class CategoryToken extends TokenField {

    public CategoryToken(String name) {
        super(name);
    }

    public String getNextValue() {
        if (total <= 0) {
            return null;
        }
        long pick = (long) (rangen.nextDouble() * total);
        for (int i = 0; i < tokens.size(); i++) {
            if (pick < cumulative.get(i)) {
                return tokens.get(i);
            }
        }
        return tokens.get(tokens.size() - 1);
    }

    /**
     * Sets the categories. Each entry is "name:weight"; entries without a
     * weight are ignored. Weights are used as given: they used to be scaled
     * down with truncation when they added up to more than 1000, which lost
     * small categories and left slots that produced null.
     *
     * @return false if the type is invalid or a weight isn't a number
     */
    public boolean initialize(int type, String[] list) {
        boolean retval = super.initialize(type);
        tokens.clear();
        cumulative.clear();
        total = 0;
        for (String entry : list) {
            StringTokenizer foo = new StringTokenizer(entry, ":");
            if (foo.countTokens() == 2) {
                try {
                    String token = foo.nextToken();
                    int weight = Integer.parseInt(foo.nextToken().trim());
                    if (weight > 0) {
                        total += weight;
                        tokens.add(token);
                        cumulative.add(total);
                    }
                } catch (NumberFormatException nfe) {
                    nfe.printStackTrace();
                    retval = false;
                }
            }
        }
        return retval;
    }

    private final Random rangen = new Random();
    private final List<String> tokens = new ArrayList<>();
    /** Running totals of the weights, in the same order as tokens. */
    private final List<Long> cumulative = new ArrayList<>();
    private long total = 0;
}
