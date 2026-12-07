package io.github.xandoid.javapeppers.habanero.util.secrets;

/**
 * Looks up secrets for one kind of {@code ${name:reference}} reference in a
 * setting (see {@link SecretResolver}). env, file and sysprop are built in.
 * <p>
 * To add one, for a secrets manager for example, implement this interface
 * and either list the class in a
 * {@code META-INF/services/io.github.xandoid.javapeppers.habanero.util.secrets.SecretProvider}
 * file in your jar, so it is found automatically, or call
 * {@link SecretResolver#register(SecretProvider)}.
 */
public interface SecretProvider {

    /**
     * @return the name used in references, such as "vault" for
     * {@code ${vault:...}}: a letter, then letters, digits, '_', '.' or '-'
     */
    String name();

    /**
     * Looks up a secret.
     *
     * @param reference the text after the colon, such as "DB_PWD" in
     *                  {@code ${env:DB_PWD}} (without any ":-default")
     * @return the secret, or null if there is none (the reference's default
     * is used if it has one; otherwise resolution fails)
     * @throws SecretException if the secret exists but can't be read
     */
    String resolve(String reference);
}
