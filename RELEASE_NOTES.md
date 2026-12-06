# Release notes

## 1.0 (December 5, 2026)

The first release with a Maven build, a test suite and continuous
integration. It modernizes the code for current Java, fixes 103 bugs found
by the new tests, and adds CSV, JSON Lines and HTTP support and secret
references for passwords.

**Requirements:** Java 21 or later, built with Maven (`mvn verify`). Tested
on Java 21 and 25.

**Download:** `javapeppers-1.0.jar`, attached to the GitHub release and built
from tag `v1.0`. Its SHA-256 checksum is

```
7e1d9d75b82cb9994d82db3f7a526db4b9665244d1cca9203c11e146ed818e1f
```

Check a download with `shasum -a 256 javapeppers-1.0.jar` (macOS) or
`sha256sum javapeppers-1.0.jar` (Linux). The checksum identifies that
particular jar: jars record when they were built, so building the tag
yourself gives a jar with the same contents but a different checksum.

### Highlights

- **103 bugs fixed**: 25 critical, 38 high, 36 medium and 4 low, 7 of them
  security-related. The README's "Bugs fixed during modernization" section
  lists each one with its effect and fixing commit. The most serious:
  - silent data loss: Excel rows with an empty last column, Kafka records
    still buffered at the end of a run, JMS messages, rows overwritten when
    `max_rows` rotated an output file
  - silent corruption: `DECIMAL` values kept to about 7 digits, large
    integers losing digits, every REST call made with the first record's
    values, `DecryptionTransform` decrypting only the first record
  - processes that hung (Excel reader, `ShellProcess` with large output,
    `MultiplexConnector` start-up, JMS reader) or ended the JVM
    (`System.exit` in `ParserFactory` and `RecordFile`)
  - security: passwords written to logs, XML external entities (XXE)
    allowed, `SendMail` attaching every file in a folder, a JVM-wide trust
    store changed by `SOAPHTTPProcess`
- **Secret references.** Settings can name a secret instead of containing
  it: `${env:NAME}`, `${file:/path}` or `${sysprop:name}`, with
  `${env:NAME:-default}` defaults. They work in properties files and
  dataflow configs, and other secret stores can be added as plug-ins
  (`SecretProvider`). See the README.
- **New classes**
  - `CsvBuilder`: RFC 4180 CSV with proper quoting; settings `delimiter`,
    `quote_all`, `line_ending`
  - `JsonLinesBuilder` and `JsonLinesParser`: one JSON object per line,
    with values keeping their types; setting `fields`
  - `HttpWriter`: sends records to an HTTP endpoint, with batching,
    retries, headers and Basic authentication
- **New settings**
  - `FileRecordWriter`: `trim="false"` writes records exactly (needed for
    CRLF line endings and tab-delimited lines with empty end fields)
  - `XMLDocReader`: `nodename`, so it can be set up from a dataflow config
- **Tests and CI**: 486 tests, run by GitHub Actions on Java 21 and 25 for
  every push and pull request.

### Changes that may affect existing users

Most fixes only make broken things work. These change behavior that
working setups could depend on:

**API**
- `java.util.Observer`/`Observable` are replaced by typed listener
  interfaces: `ConnectorListener`, `MultiplexListener`, `RunnableListener`,
  `FlowEventListener`, `ExcelReaderEventModel.Listener`, and in habanero
  `ProcessListener` and `UtlRunnable.Listener`. Code that registered
  observers must implement these instead. `RecordConnector` no longer
  reports failure as a count of -1; `connectorFinished` says whether
  `minrows` was met. Listeners are notified in the order they were added.
  Observers named in dataflow configs keep their class names, so configs
  are unchanged.
- `RecordConnector.addObserver(Object)` is removed (nothing read what it
  stored).

**Parsed values**
- `DECIMAL` fields are `BigDecimal`, not `Float`. Fixed-format `INTEGER`
  fields are exact `Integer` or `Long` values.
- `DelimiterParser` with a comma removes CSV quotes (`""` becomes `"`),
  keeps trailing empty values, and gives missing values on short lines as
  null instead of failing.
- `JSONParser` reads numbers and booleans as their JSON text, and JSON
  null as null, instead of failing.

**Runs and output**
- `minrows` counts records actually read. Before, 3 records passed
  `minrows=4`.
- A run whose connector didn't meet `minrows`, or whose runnable failed,
  is now reported as failed; `ProcessLauncher` used to report success.
- `FileRecordWriter` with `max_rows` writes later rows to numbered files
  (`out.txt`, `out-1.txt`, ...) instead of overwriting the first file.
- `DBRecordWriter` matches field names to columns regardless of case.
- `FileTreeReader` returns its listing sorted.
- The Excel reader without `col.list` returns every column across the
  sheet's width, with empty cells as "".
- `ParserFactory` returns null for a missing format file, and `RecordFile`
  treats an unreadable file as empty; both used to end the JVM.
- `SpecificationBuilder` writes the format-file layout the parsers read.
- `MultiplexConnector` rejects different numbers of sources and
  destinations, and with no sources reports finished at once.

**Configuration**
- Text of the form `${name:...}` in properties files and dataflow configs
  is now a secret reference; one that can't be resolved stops the file or
  config from loading. Write `$${...}` to keep it literally. (`${HOME}`,
  with no colon, is left alone.)
- `MiscUtil.mapString` replaces only `%key%` tokens for keys it knows and
  keeps any other `%` text as written; it used to drop every `%`.
- XML external entities, external DTDs and XInclude are rejected when
  reading XML documents and dataflow configs.
- `SOAPHTTPProcess` sets `javax.net.ssl.trustStore` only from its
  `TRUST_STORE` setting; it no longer guesses one.
- Base64 passwords flagged as encrypted (such as `db.encrypted.pwd=true`)
  still work but log a warning; base64 isn't encryption. A value from a
  secret reference is never decoded.
- Dataflow configs can use any parser class, created like a builder from
  its attributes; only four were recognized before.

**Removed**
- The `ancho` package (a console demo and a JUnit 3 test that never ran),
  the `poblano.test` demo programs, the empty `MQSourceReader`, and an
  empty Groovy test skeleton.
- JUnit 4 is no longer a dependency of the library.
- `MqttMuxWriter` no longer copies every payload to `log.txt`.

### Not covered by tests

These need external systems or a screen, and are unchanged except for
compile fixes: the Swing user interfaces, the Oracle, Hive and StreamSets
classes, IBM MQ (`poblano.mq`), `RESTConnectionSSL` and
`ExecuteDB2Procedure`.
