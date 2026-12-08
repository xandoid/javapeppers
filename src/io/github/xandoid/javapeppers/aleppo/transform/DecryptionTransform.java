package io.github.xandoid.javapeppers.aleppo.transform;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.DataCapsule;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;

import javax.crypto.Cipher;
import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.security.KeyFactory;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;

/**
 * Decrypts a field with RSA, using the private key in the file named by
 * key_file: it reads input_field and writes the result to output_field.
 * EncryptionTransform does the reverse.
 */
public class DecryptionTransform extends RecordTransform {

    @Override
    public RecordCapsule doTransform(RecordCapsule input) {
        if (!initialized) {
            initialized = doInitialization();
        }
        // Decrypt every record (this used to sit inside the block above, so
        // only the first record was decrypted).
        if (initialized) {
            if (input.getField(input_field) != null && !input.getField(input_field).isNull()) {
                byte[] foo = (byte[]) input.getField(input_field).getData();
                String txt = decrypt(foo, pkey);
                DataCapsule dc = new DataCapsule(output_field, txt);
                input.addDataCapsule(dc, false);
            }
        }
        return input;
    }

    @Override
    public boolean doInitialization() {
        boolean retval = true;

        if (pmap.containsKey("input_field")) {
            input_field = (String) pmap.get("input_field");
        }
        if (pmap.containsKey("output_field")) {
            output_field = (String) pmap.get("output_field");
        }

        if (pmap.containsKey("key_file")) {
            try {
                pkey = getPrivateKey((String) pmap.get("key_file"));
                if (pkey == null) {
                    retval = false;
                }
            } catch (Exception e) {
                retval = false;
                e.printStackTrace();
            }
        }
        return retval;
    }

    private static PrivateKey getPrivateKey(String filename) {
        PrivateKey retval = null;
        try {
            File f = new File(filename);
            byte[] keyBytes = new byte[(int) f.length()];

            try (DataInputStream dis = new DataInputStream(new FileInputStream(f))) {
                dis.readFully(keyBytes);
                dis.close();
                PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(keyBytes);
                KeyFactory kf = KeyFactory.getInstance("RSA");
                retval = kf.generatePrivate(spec);
            }
        } catch (IOException | NoSuchAlgorithmException | InvalidKeySpecException e) {
            e.printStackTrace();
        }
        return retval;
    }

    private static String decrypt(byte[] text, PrivateKey key) {
        String retval = null;
        byte[] decryptedText = null;
        try {
            // get an RSA cipher object and print the provider
            final Cipher cipher = Cipher.getInstance("RSA");

            // decrypt the text using the private key
            cipher.init(Cipher.DECRYPT_MODE, key);
            decryptedText = cipher.doFinal(text);

        } catch (Exception ex) {
            ex.printStackTrace();
        }
        if (decryptedText != null) {
            retval = new String(decryptedText);
        }
        return retval;
    }

    protected boolean initialized = false;
    protected String input_field = null;
    protected String output_field = null;
    protected PrivateKey pkey = null;

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                optional("input_field", "the field to read"),
                optional("output_field", "the field to write"),
                required("key_file", "the key file").file());
    }
}
