package io.github.xandoid.javapeppers.aleppo.transform;

import static io.github.xandoid.javapeppers.aleppo.common.Settings.*;
import io.github.xandoid.javapeppers.aleppo.common.Settings;
import io.github.xandoid.javapeppers.aleppo.common.RecordCapsule;
import org.apache.commons.codec.binary.Base64;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.zip.GZIPInputStream;

public class FieldDecoder extends RecordTransform {

    @Override
    public RecordCapsule processRecord(RecordCapsule input) {

        if (field != null && input.getField(field) != null && !input.getField(field).isNull()) {
            String encoded = input.getField(field).getData().toString();
            // Decode to bytes and gunzip those directly: the compressed data is
            // binary and must not pass through a String.
            byte[] zipped = Base64.decodeBase64(encoded);
            try (GZIPInputStream gzis = new GZIPInputStream(new ByteArrayInputStream(zipped))) {
                input.getField(field).setData(new String(gzis.readAllBytes(), StandardCharsets.UTF_8));
            } catch (IOException e) {
                // TODO Auto-generated catch block
                e.printStackTrace();
            }
        }
        return input;
    }

    @Override
    public boolean doInitialization() {
        boolean retval = true;
        if (pmap.containsKey("field")) {
            field = (String) pmap.get("field");
        } else {
            retval = false;
        }
//		if (pmap.containsKey("codec")) {
//			codec = (String) pmap.get("codec");
//		}
        return retval;
    }

    @Override
    public RecordCapsule doTransform(RecordCapsule input) {
        // TODO Auto-generated method stub
        return null;
    }

    private String field = null;
//	private String codec = null;

    /** The settings this step reads from its element in a dataflow config. */
    @Override
    public Settings settings() {
        return Settings.of(
                required("field", "the field to decode"));
    }
}
