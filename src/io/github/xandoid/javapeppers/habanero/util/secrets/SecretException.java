package io.github.xandoid.javapeppers.habanero.util.secrets;

/**
 * A secret reference couldn't be resolved. The message names the reference,
 * never a secret value.
 */
public class SecretException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public SecretException(String message) {
        super(message);
    }

    public SecretException(String message, Throwable cause) {
        super(message, cause);
    }
}
