package io.github.xandoid.javapeppers.habanero.util.misc;

/**
 * Decodes passwords the old way javapeppers 1.x "encrypted" them (base64,
 * applied twice) and prints the result. This is encoding, not encryption:
 * anyone can decode it. Prefer a ${env:...} or ${file:...} secret reference.
 *
 * @author Gary Anderson
 */
public class DecryptPWDString {

    /**
     * @param args the strings to be decoded
     */
    public static void main(String[] args) {
        for (String arg : args) {
            System.out.print(arg + ":");
            System.out.println(MiscUtil.decodeB64String(arg));
        }
    }

}
