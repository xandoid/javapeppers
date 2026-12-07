/**
 *
 */
package io.github.xandoid.javapeppers.aleppo.reader;


import io.github.xandoid.javapeppers.habanero.util.secrets.SecretResolver;
import io.github.xandoid.javapeppers.habanero.util.misc.MiscUtil;
import org.apache.logging.log4j.LogManager;

/**
 * This class is an implementation of SourceReader in the context of a database
 * read.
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
