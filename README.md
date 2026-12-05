# javapeppers

[![Tests](https://github.com/xandoid/javapeppers/actions/workflows/tests.yml/badge.svg?branch=master)](https://github.com/xandoid/javapeppers/actions/workflows/tests.yml)

javapeppers is general purpose ETL program at it's core, but it has the additional ability to do general processing that is not necessarily related to ETL.

## Passwords and other secrets

Settings in properties files and in dataflow configs can refer to secrets
instead of containing them:

```properties
db.pwd   = ${env:ORDERS_DB_PWD}                  # an environment variable
mail.pwd = ${file:/run/secrets/smtp_password}    # a file's contents (Docker and Kubernetes secrets)
api.key  = ${sysprop:api.key}                    # a Java system property: -Dapi.key=...
```

```xml
<writer class="com.codeondemand.javapeppers.aleppo.writer.HttpWriter"
        url="https://api.example.com/events" header.Authorization="Bearer ${env:API_TOKEN}"/>
```

- A reference can be all of a value or part of it, and `${env:PORT:-8080}`
  gives a default for when there is no value.
- `$${...}` is written as a literal `${...}`. Text like `${HOME}`, with no
  provider name, is left alone.
- A reference that can't be resolved stops the properties file or the config
  from loading, with an error that names the reference (never a secret).
- A file's contents lose one trailing line break.

Other secret stores (a vault or a cloud secrets manager) can be added by
implementing `com.codeondemand.javapeppers.habanero.util.secrets.SecretProvider`
and listing the class in
`META-INF/services/com.codeondemand.javapeppers.habanero.util.secrets.SecretProvider`
in your jar; it is then used for `${name:...}` references with its name.

Older configs stored passwords base64-encoded and flagged them as encrypted
(for example `db.encrypted.pwd=true`). Those still work, but base64 isn't
encryption, so each one logs a warning. Replacing the value with a reference is
enough: a value that comes from a reference is never decoded, even if the
"encrypted" flag is still set.  