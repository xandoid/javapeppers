# Release notes

## 2.0 (not yet released)

The packages are renamed from `com.codeondemand.javapeppers` to
`io.github.xandoid.javapeppers`, and the Maven group ID from
`com.codeondemand` to `io.github.xandoid`. The `codeondemand.com` domain the
old names were based on is no longer the project's, and `io.github.xandoid`
is tied to the project's GitHub account (Maven Central accepts it as a group
ID). Class names and packages below the root are the same.

Component settings now have types, which configs are checked against, and a
new `ComponentCatalog` command lists every component and its settings (see
"New" and "Behavior changes").

### Upgrading

- **Maven:** change the dependency's group ID to `io.github.xandoid`.
- **Java code:** replace the package root in your imports and any fully
  qualified names, then recompile. One search and replace does it:
  ```
  grep -rl com.codeondemand.javapeppers src | xargs sed -i '' 's/com\.codeondemand\.javapeppers/io.github.xandoid.javapeppers/g'
  ```
  (On Linux, use `sed -i` without the `''`.)
- **Dataflow and MQTT task configs keep working unchanged.** A class named
  the old way (`class="com.codeondemand.javapeppers.aleppo.writer.FileRecordWriter"`,
  an `AleppoProcess` runnable, an MQTT task's `classname`) is mapped to its
  new name, and each old name is logged once as a warning so you can update
  the config when convenient. The same search and replace updates configs.
- **Secret provider plug-ins:** rename the services file to
  `META-INF/services/io.github.xandoid.javapeppers.habanero.util.secrets.SecretProvider`
  and recompile against 2.0. A plug-in recompiled against 2.0 but still listed
  under the old file name is found, with a warning. One still compiled
  against the old interface can't work and is reported, not silently
  skipped.
- **`MultiplexConnector` is now `ConnectorMultiplexer`.** It was never a
  connector (a config can't name it): it runs several RecordConnectors and
  says when all have finished. The old name still compiles, deprecated, until
  3.0. A `MultiplexListener` now receives a `ConnectorMultiplexer`, so change
  the parameter type of `allConnectorsFinished` in your listeners.
- **`AleppoConstants` metadata keys:** `ALEPPO_DC_MDATA_TYPE_KEY` held
  `"typeName"`, not the `"type"` code, so it is now
  `ALEPPO_DC_MDATA_TYPE_NAME_KEY`; the code is `ALEPPO_DC_MDATA_SQL_TYPE_KEY`.
  `ALEPPO_DC_MDATA_PRECISION_KEY` is removed (nothing set `"precision"`; use
  `ALEPPO_DC_MDATA_SCALE_KEY`), as are the unused `ALEPPO_DB_SCHEMA_DEFAULT`,
  `ALEPPO_DB_TABLE_DEFAULT` and `ALEPPO_CONFIG_XX_TAG`. The key strings
  themselves are unchanged, and `AleppoConstants` can no longer be
  instantiated or extended.
- **`KeyedRecordParser` is now `LayoutRecordParser`,** the base of the
  parsers that take their layout from a format file. Its unused key list
  (`addKeySpecification`, `isKeyField`) is removed: a field's `isKey()` was
  already what decided the key. It gains `getFields()`.
- **`ParserFactory.createParser(int, Object)` is replaced** by
  `ParserFactory.delimited(delimiter, formatFile)` and
  `ParserFactory.fixedFormat(formatFile)`, which return the parser's own
  type. The `*_PARSER` constants are removed (three of them did nothing).
- **Editor schema hint:** the path to `dataflow.xsd` in the repository
  changed; see the README for the new `xsi:noNamespaceSchemaLocation` value.

### New

- **Typed settings.** A component can say what kind of value each setting
  takes: `.flag()` (true or false), `.count()` (a whole number, 0 or more),
  `.number()`, `.oneOf(...)` (a fixed list, matched in any case), `.file()`,
  `.folder()` or `.secret()`. Every built-in component's settings are typed.
  `Settings.Setting` has two more components (`type`, `choices`); its 1.1
  constructor still works and makes a text setting.
- **`ComponentCatalog`** (in `aleppo.process`) lists the components a config
  can use, as JSON for tools or Markdown for people: each one's class, the
  element it goes in, and its settings with type, default, choices and
  description. `--package` adds your own packages.
- **Config editor.** `FlowEditor` (in `aleppo.editor`) is a Swing window
  for building and editing dataflow configs: a tree of the flow, a form per
  element with a field for each setting, the XML as it will be saved, and
  problems listed as you type. Saving keeps comments and formatting. FlatLaf
  is an optional runtime dependency for its look.
- **`ConfigurationLoader.check(String)`** reports every problem in a config
  with the element it is in, without setting anything up.
- **Editor suggestions.** `dataflow.xsd` now includes a generated
  `dataflow-components.xsd`, so an editor using the schema suggests the
  built-in classes for each element and the settings they take, with their
  descriptions. The suggestions accept anything; the loader still checks
  each class's own settings. `ComponentCatalog --format xsd` regenerates it.
- `DelimiterParser` has a no-argument constructor (comma-separated).
- `FlowControlReader` and `FlowControlWriter` declare their settings, so
  configs using them are checked like the rest.

### Behavior changes

- **A setting's value must fit its type,** or the config is rejected when it
  loads, naming the component, the setting and the value as written (a
  `${...}` reference is checked after it is filled in, but the message shows
  the reference, never the secret). Before, a bad flag such as
  `append="yes"` silently meant false, and a bad number crashed the component
  when it started. Blank values aren't checked.
- `FileRecordWriter`'s `doTS="false"` used to turn timestamps *on* (any value
  did); it now means false.
- `TemplateTransform`'s `append` and `SanitizeTransform`'s `type` now match in
  any case (`YES`, `Passport_Number`), as the type check does.
- **Format files know every standard SQL type name.** A parser format file's
  type (and `MiscUtil.getSQLType`) used to recognize 11 names and silently
  treat anything else, typos included, as `OTHER`. It now knows every
  `java.sql.JDBCType` name (`bigint`, `blob`, `long varchar`, ...), a few
  database names (`varchar2`, `number`, `datetime`) and plain type codes,
  and an unknown name is logged as a warning naming the file and field. The
  old names map as before (`varchar` is still `CHAR`).
- **Both layout parsers convert values the same way.** `DelimiterParser` and
  `FixedFormatParser` used to convert different sets of types, each in its
  own way. Now, for both: integer types (including
  `bigint`) become an Integer, Long or BigInteger; `float`/`real`, `double`,
  `decimal`/`numeric`, `date`, `time`, `timestamp` and `boolean` are
  converted; other types stay text. A value that doesn't fit its type is
  null, with one warning per field, instead of being silently null (a bad
  integer), ending the flow (a bad decimal) or printing a stack trace (a bad
  timestamp). A fraction in an integer field is dropped; `.5` no longer
  turns the field into a float for later records.
- **`DelimiterParser`'s delimiter is taken as written,** not as a regular
  expression (`.` used to match every character), with `\t` for a tab and a
  backslash before any other character meaning that character (so `\|`
  still works). Quoted values work with any delimiter, not only commas.
  Unquoted values are trimmed and quoted ones keep their spaces, with or
  without a format file (without one, values used to keep their spaces and a
  blank value wasn't null).

### Fixes

- **`NullAction` swallowed interrupts.** Interrupted while waiting its
  delay, it printed a stack trace and cleared the thread's interrupted flag,
  so a flow asked to stop carried on. It now keeps the flag and passes the
  record on. A blank `delay` now means none instead of failing when the flow
  starts.
- **A record from a delimited parser couldn't be written as fixed format.**
  `DelimiterParser` records a length of -1 for a field without a position;
  `FixedFormatBuilder` threw on it, and `SpecificationBuilder` wrote the -1
  into a format file the fixed-format parser rejects. Both now use one rule:
  a length that is missing, below 1 or not a number is 10, so the spec
  matches what `FixedFormatBuilder` writes. (`SpecificationBuilder` used 1
  for a missing length.)
- **A format file line with too few values moved every later field.** A
  line such as `NAME,VARCHAR` (no is-key) was skipped without a word, and
  each later field of a delimited record then read the next column's value.
  It is now an error naming the file and line, as is a line with 4 or 6+
  values, a field without a name, or an is-key other than true or false (in
  any case; `yes` used to mean false). A second field with the same name is
  a warning. Lines starting with `#` are comments.
- **`FixedFormatParser` lost a field cut short by the end of the line.**
  When a line's trailing spaces had been stripped, its last field read as
  null; it now gets the part that is there (a field starting past the end is
  still null). A blank line now gives no record instead of a record of
  nulls, for both layout parsers, and `FixedFormatParser` skips `dummy...`
  fields as `DelimiterParser` does.
- **A fixed-format parser with a line missing its start and length** was
  created anyway and threw `StringIndexOutOfBoundsException` on the first
  record. `ParserFactory` now refuses to create it, logging the file and
  field; a start or length that isn't a whole number (which used to throw
  out of the factory) is reported the same way, for both parsers. Spaces
  around the numbers are allowed. `FieldSpecification` keeps only its
  `(start, length, type)` constructor; the unused ones and `isBinary` are
  removed.
- **SimpleRecordConcentrator never returned totals.** It set each sum on the
  record instead of the field, returned the last record read rather than its
  totals, and never started over for a new key. Each record it returns now
  holds the totals of one key's run of records.
- **TransformFilter passed every record.** It loaded its stylesheet but never
  used it. It now turns each record into XML (a `<record>` element with an
  element per field), runs the stylesheet on it, and passes the record when
  the output is `true`. Its `file` setting is now required.
- **GridGeocodeGenerator ignored `lat_incr` and `long_incr`,** though they
  were required. They are now optional, and when given the locations are
  points of that grid (min, min + step, ... up to max). Its debug log no
  longer swaps latitude and longitude.
- **FlowControlWriter's standard-output switch didn't work:** it checked for
  `flowcontrol.stdout` but read `flowcontrol.to_stdout`. Either name now
  works.
- **DelimiterBuilder failed to set up without a `delimiter` setting,**
  though the setting is optional.
- ReadTableMetaData printed every record to standard output; it now logs at
  debug level.
- `MqttSubscriber.unsubscibe` and `MqttReader.unsubscibe` are now
  `unsubscribe`; the misspelled names stay, deprecated, until 3.0.

- **A file writer that couldn't open its file was run anyway,** and the run
  failed on its first record with a NullPointerException. Now the config is
  rejected when it loads, before any record is read, saying why:
  `FileRecordWriter couldn't open its file: the folder out doesn't exist`
  (also for SplitFileWriter and GZIPDataFileWriter). Writers keep the reason
  (`DestinationWriter.getOpenFailure()`). SplitFileWriter no longer prints
  each file's name to standard output.
- **`ConfigurationLoader.initialize(name)` found configs only on the
  classpath,** so `ProcessLauncher examples/flow.xml` failed with "Unable to
  load file". It now reads a file on disk by that path if there is one, and
  otherwise looks on the classpath as before.

- **`cloneDC()` on a `RecordCapsule` dropped every field.** The copy had the
  record's name, value and metadata but no fields or keys. It now copies
  each field with its own `cloneDC()`, including nested records, and the key
  list, so changing the copy doesn't change the original. Field and
  metadata values themselves are shared, as before. `RecordCapsule.cloneDC()`
  now returns `RecordCapsule`, so callers no longer need a cast. A subclass
  of `RecordCapsule` that overrides `cloneDC()` must return `RecordCapsule`.

## 1.1 (December 7, 2026)

Dataflow configs are now checked for mistakes when they load, and a run that
fails partway is reported as failed. Before, many mistakes in a config were
silently ignored or crashed the loader, and a run that stopped at a bad
record could still report success.

**Requirements:** unchanged: Java 21 or later, built with Maven.

**Download:** `javapeppers-1.1.jar`, attached to the GitHub release and built
from tag `v1.1`. Its SHA-256 checksum is

```
2fbca8578135b2e811d71747c85cb3cdb3fc07678cd159ff20c27b46f9d26740
```

(Rebuilt on December 8, 2026, after the repository history was rewritten
to remove personal and internal details from old commits. Only the text of
PDFWriter's test document changed; other classes differ only in line
numbers.)

Check a download with `shasum -a 256 javapeppers-1.1.jar` (macOS) or
`sha256sum javapeppers-1.1.jar` (Linux). The build is reproducible: building
tag `v1.1` yourself (`mvn package`) gives a byte-identical jar with this
checksum, so you can also check the download against your own build.

**Before upgrading:** load each of your dataflow configs once with 1.1. A
config with a mistake that 1.0 ignored now fails to load, with an error
saying what to fix and where. See "Changes that may affect existing users".

### Highlights

- **Config mistakes are caught when a config loads.** Instead of crashing or
  being ignored, a mistake stops the config from loading, with one error
  that names the element, where it is, and what's wrong:
  ```
  Dataflow config: <wirter> at dataflow/connector/destination isn't a known element (did you mean <writer>?)
  Dataflow config: <writer> at dataflow/connector/destination: HttpWriter has no setting 'ulr' (did you mean 'url'?)
  Dataflow config: <connector> at dataflow: minrows must be a whole number, 0 or more (or a ${...} reference), not 'ten'.
  ```
  Three checks run, in order:
  - Every element must be one the loader knows.
  - The config must match `dataflow.xsd`, a schema shipped in the jar. It
    covers what goes inside what, that every component names its class, and
    the values of `doheader`, `minrows`, `maxrows`, `instances` and `iskey`.
    Name the schema on `<dataflow>` and editors such as IntelliJ check and
    complete configs as you type (see the README).
  - Every component's attributes must be settings that component reads, and
    its required settings must be given. Every built-in component declares
    its settings, except `AleppoProcess`, which passes its settings on to
    the runnable it names.

  All three checks run before any component is set up, so a rejected config
  has no effects. A writer doesn't open, or empty, its output file first.
- **Failed runs are reported as failed.** When a record can't be read,
  processed or written, the connector stops there, as before. Now it also
  logs why (`Connector stopped after 1 record(s): a destination couldn't
  write record 2`), and `ProcessLauncher` and `MQTTProcessLauncher` report
  the run as failed. Before, the run was reported as successful. An
  exception from a writer or source used to end the connector's thread
  silently. `RecordConnector.getFailure()` gives the reason in code.
- **Fixes**
  - `FileOutput` with `max_rows` started the same file over, discarding
    earlier events. It now moves on to numbered files (`events.txt`,
    `events-1.txt`, …), or keeps one file with `append="true"`, as
    `FileRecordWriter` does.
  - `NullRecordParser` ignored its `record` and `field` settings in a config.
  - `instances="${env:...}"` didn't work. References now work in every
    attribute, including class names.
  - A missing optional setting was logged as an error for every config,
    which hid real errors. A correct config now loads with no errors logged.
  - `FileOutput` threw an exception for a missing file name. It treated a
    blank one as success, then threw on every event.

### Changes that may affect existing users

**Configs that may no longer load.** These were ignored, or failed later,
in 1.0:
- **Elements:**
  - an element the loader doesn't know (use XML comments for notes)
  - an element in the wrong place, such as a `<writer>` inside `<process>`
- **Classes:**
  - a component with no `class`, a class that can't be found, or one of the
    wrong kind (a transform in `<filter>`)
  - an observer class that isn't a `FlowEventListener`. These were skipped
    before.
- **Settings on built-in components:**
  - a setting the component doesn't read, including a misspelled one or an
    old, unused one. Remove it.
  - a missing required setting. A setting is required only where the
    component can't work without it:
    - **Writers:** `HttpWriter` `url`; `KafkaWriter` `brokerlist`, `topic`,
      `keyfield`, `msgfield`; `JMSTopicWriter` `jms.host`, `jms.port`;
      `FileRecordWriter` and `SplitFileWriter` `file` or `field`
    - **Readers:** `file` for the file readers; `nodename` for
      `XMLDocReader`
    - **Parsers:** `file` for `FixedFormatParser`
    - **Process steps:** `url` for `RESTProcess`; `file` for
      `SOAPHTTPProcess`, `KeyFilter` and `XSLTTransform`; `command` for
      `ShellProcess`; the `SendMail` action's server, login and addresses;
      `file` and `delimiter` for `DataValueTransform`; `key_file` for the
      encryption transforms; `field` for `FieldDecoder`; `field` and
      `splits` for `HashSplitGenerator`; `field` and `type` for
      `SanitizeTransform`; `file` and `output_tag` for `TemplateTransform`;
      the grid for `GridGeocodeGenerator`
    - **Observers:** `file` for `FileOutput`
- **Values and structure:**
  - a value that isn't valid for `doheader` (true or false), or for
    `minrows`, `maxrows` or `instances` (whole numbers)
  - a connector with a source but no `<destination>`, or a destination with
    no `<writer>`

Your own components (readers, writers, steps and so on) aren't checked until
they declare their settings by overriding `settings()`, even if they extend
a library class that declares some.

**Runs:**
- A run in which a record fails is now reported as failed, rather than
  ending early and reporting success.
- The `boolean` passed to `ConnectorListener.connectorFinished` now means
  "succeeded" (false if `minrows` wasn't met *or* a record failed). Before,
  it was only "minrows met". Existing implementations compile unchanged.

**Output files:**
- `FileOutput` with `max_rows` writes numbered files instead of reusing one.

### For developers

- **Settings declarations.** A component can declare its settings by
  implementing `Configurable.settings()` (`FlowNode` and `DestinationWriter`
  already implement `Configurable`, with "not declared" as the default):
  ```java
  @Override
  public Settings settings() {
      return Settings.of(
              required("url", "where to send records"),
              optional("method", "POST, PUT or PATCH", "POST"),
              prefix("header.", "an extra request header"));
  }
  ```
  A subclass can extend its parent's list with
  `super.settings().and(...)`.
- **Default methods.** `FlowNode.doInitialization()` now returns true by
  default, and `RecordProcessor.done()` does nothing by default. Override
  them only when a component has setup or finishing work. 42 empty
  overrides were removed from the library.
- **`BlockingFilter` extends `RecordFilter`.** It used to extend
  `RandomPercentageFilter`.
- **Design proposal.** `docs/design/schema-2.0.md` proposes shared record
  schemas for 2.0, to replace per-value `DataCapsule` metadata.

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
a90167c19a48fb8c24908862893efa086c00091f6b5b88dc0db9d751bc33733b
```

(Rebuilt on December 8, 2026, after the repository history was rewritten
to remove personal and internal details from old commits. Only the text of
PDFWriter's test document changed; other classes differ only in line
numbers.)

Check a download with `shasum -a 256 javapeppers-1.0.jar` (macOS) or
`sha256sum javapeppers-1.0.jar` (Linux). The build is reproducible: building
tag `v1.0` yourself (`mvn package`) gives a byte-identical jar with this
checksum.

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
