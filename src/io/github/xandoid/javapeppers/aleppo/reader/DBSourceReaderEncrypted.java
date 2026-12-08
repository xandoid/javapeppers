package io.github.xandoid.javapeppers.aleppo.reader;


import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

/**
 * A DBSourceReader whose db.pwd property holds a password base64-encoded the
 * old way, decoded before use. Prefer a ${env:...} or ${file:...} secret
 * reference with DBSourceReader.
 *
 * @author gfa
 */
public class DBSourceReaderEncrypted extends DBSourceReader {


    protected String decryptPWD(String input) {
        String retval = null;
        // (This used to log the stored and decoded passwords at debug level.)
        retval = SecretResolver.decodeLegacy(input, "db.pwd");
        return retval;
    }

    private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger("DBSourceReaderEncrypted");


}
