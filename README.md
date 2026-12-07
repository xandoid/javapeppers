# javapeppers

[![Tests](https://github.com/xandoid/javapeppers/actions/workflows/tests.yml/badge.svg?branch=master)](https://github.com/xandoid/javapeppers/actions/workflows/tests.yml)

javapeppers is general purpose ETL program at it's core, but it has the additional ability to do general processing that is not necessarily related to ETL.

It needs Java 21 or later and builds with Maven (`mvn verify`). What changed in each release is in [RELEASE_NOTES.md](RELEASE_NOTES.md).

## Checking dataflow configs

Dataflow configs are checked when they're loaded, against
[`dataflow.xsd`](src/io/github/xandoid/javapeppers/aleppo/process/dataflow.xsd),
which ships in the jar. A config with a mistake doesn't load, and the error
says what and where, for example:

```
Dataflow config: <wirter> at dataflow/connector/destination isn't a known element (did you mean <writer>?)
Dataflow config: <connector> at dataflow: minrows must be a whole number, 0 or more (or a ${...} reference), not 'ten'.
```

To have your editor check and complete a config as you type, name the schema
on its `<dataflow>` element. The loader ignores this hint and fetches nothing:

```xml
<dataflow xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:noNamespaceSchemaLocation="https://raw.githubusercontent.com/xandoid/javapeppers/master/src/io/github/xandoid/javapeppers/aleppo/process/dataflow.xsd">
```

The schema covers what goes inside what, that every component names its
class, and the values of the settings the framework reads (`doheader`,
`minrows`, `maxrows`, `instances`, `iskey`).

A component's own settings, such as a writer's `file` or `url`, are checked
against the list its class declares (`Configurable.settings()`): an unknown
setting is rejected with a suggestion (`HttpWriter has no setting 'ulr' (did
you mean 'url'?)`), and so is a missing required one. Every built-in component declares its
settings (except AleppoProcess, which passes its settings on to the runnable
it names), and settings are checked before any component is set up, so a
rejected config has no effects. Your own components aren't checked until they
declare their settings, even if they extend a library class that does.

Settings also have types. A flag must be `true` or `false`, a count a whole
number, a number a number, and a choice one of its values (in any case), so
`append="yes"` or `method="GET"` is rejected when the config loads
(`HttpWriter's 'method' must be POST, PUT or PATCH, not 'GET'`). A component
declares a type with `optional("retries", "...", "0").count()`,
`.flag()`, `.number()`, `.oneOf("lf", "crlf")`, `.file()`, `.folder()` or
`.secret()`; the last three aren't checked, but tell editors what to offer.

## The component catalog

`ComponentCatalog` lists every component a config can use, the element each
goes in, and its settings with their types, defaults, choices and
descriptions:

```
java -cp javapeppers.jar:<dependencies> io.github.xandoid.javapeppers.aleppo.process.ComponentCatalog \
     [--format json|markdown] [--package com.example.flows]... [--out catalog.json]
```

JSON is for tools such as config editors; Markdown is a reference to read.
The built-in components' reference is [docs/components.md](docs/components.md),
generated with `--format markdown --out docs/components.md`.
Add `--package` to include your own components (they must be on the
classpath).

## Passwords and other secrets

Settings in properties files and in dataflow configs can refer to secrets
instead of containing them:

```properties
db.pwd   = ${env:ORDERS_DB_PWD}                  # an environment variable
mail.pwd = ${file:/run/secrets/smtp_password}    # a file's contents (Docker and Kubernetes secrets)
api.key  = ${sysprop:api.key}                    # a Java system property: -Dapi.key=...
```

```xml
<writer class="io.github.xandoid.javapeppers.aleppo.writer.HttpWriter"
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
implementing `io.github.xandoid.javapeppers.habanero.util.secrets.SecretProvider`
and listing the class in
`META-INF/services/io.github.xandoid.javapeppers.habanero.util.secrets.SecretProvider`
in your jar; it is then used for `${name:...}` references with its name.

Older configs stored passwords base64-encoded and flagged them as encrypted
(for example `db.encrypted.pwd=true`). Those still work, but base64 isn't
encryption, so each one logs a warning. Replacing the value with a reference is
enough: a value that comes from a reference is never decoded, even if the
"encrypted" flag is still set.  

## Bugs fixed during modernization

Adding tests across the library in December 2026 found 103 bugs, all now fixed and covered by tests. Each is graded on one scale:

| Severity | Bugs | Meaning |
|---|---:|---|
| Critical | 25 | Lost or corrupted data without an error, a security exposure, or a hang or exit of the whole process |
| High | 38 | A feature didn't work at all, or gave wrong results without an error |
| Medium | 36 | Failed with an error in a particular setup, or was wrong only in an edge case |
| Low | 4 | Cosmetic, or affected only log messages |

7 of them were security-related (marked 🔒 below). Sambal generates synthetic test data, so its bugs are graded no higher than Medium, except an endless loop that other parts of the library also called.

<details>
<summary>Show all 103 bugs</summary>

| Severity | Area | Class | What was wrong | Effect | Fix |
|---|---|---|---|---|---|
| Critical | Core flow | Flow-control runnables | An exception skipped the completion notice | The flow waited forever | [801c4ad](https://github.com/xandoid/javapeppers/commit/801c4ad) |
| Critical 🔒 | Core flow | FlowProcessStep, property logging | Logged database passwords and other credentials | Passwords in log files | [801c4ad](https://github.com/xandoid/javapeppers/commit/801c4ad) |
| Critical | Core flow | MultiplexConnector | Start-up race lost the "all finished" notice | Listeners waited forever | [e8e89f6](https://github.com/xandoid/javapeppers/commit/e8e89f6) |
| Critical | Core flow | ProcessLauncher | Overwrote connector failures with success | Failed runs reported as successful | [e943824](https://github.com/xandoid/javapeppers/commit/e943824) |
| Critical 🔒 | Core flow | XMLDocReader, ConfigurationLoader | XML parsing allowed external entities (XXE) | A crafted XML file could read local files or reach other hosts | [8378c36](https://github.com/xandoid/javapeppers/commit/8378c36) |
| Critical 🔒 | Database | DBSourceReaderEncrypted | Logged the stored and decoded passwords | Passwords in debug logs | [b77d838](https://github.com/xandoid/javapeppers/commit/b77d838) |
| Critical | Messaging | JMSTopicReader | Kept only the latest message | Messages lost, then read() hung | [cce9cdd](https://github.com/xandoid/javapeppers/commit/cce9cdd) |
| Critical | Messaging | JMSTopicWriter | Returned true when the send threw | Lost messages reported as sent | [cce9cdd](https://github.com/xandoid/javapeppers/commit/cce9cdd) |
| Critical | Messaging | KafkaWriter | close() didn't flush the producer | Buffered records lost at the end of a run | [fb550bb](https://github.com/xandoid/javapeppers/commit/fb550bb) |
| Critical | Parsers & builders | FixedFormatParser | INTEGER parsed through Float | Digits lost above 16,777,216 | [25319d3](https://github.com/xandoid/javapeppers/commit/25319d3) |
| Critical | Parsers & builders | FixedFormatParser | A field ending exactly at the end of the line was dropped | Last field silently null | [25319d3](https://github.com/xandoid/javapeppers/commit/25319d3) |
| Critical | Parsers & builders | FixedFormatParser, DelimiterParser | DECIMAL parsed as Float | Only about 7 significant digits kept | [25319d3](https://github.com/xandoid/javapeppers/commit/25319d3) |
| Critical | Parsers & builders | ParserFactory | System.exit(1) on a missing format file | The whole JVM ended | [25319d3](https://github.com/xandoid/javapeppers/commit/25319d3) |
| Critical | Processing | DecryptionTransform | Decrypted only the first record | Later records passed through still encrypted | [d40292e](https://github.com/xandoid/javapeppers/commit/d40292e) |
| Critical | Processing | FieldDecoder, MiscUtil | The base64 "decode" helper encoded instead | Fields were never decoded | [d40292e](https://github.com/xandoid/javapeppers/commit/d40292e) |
| Critical | Processing | RESTProcess | The URL was built once, from the first record | Every record was queried with the first record's values | [bfc2d25](https://github.com/xandoid/javapeppers/commit/bfc2d25) |
| Critical | Processing | ShellProcess | Waited for the command to exit before reading its output | Deadlock on output over about 64 KB | [e789f87](https://github.com/xandoid/javapeppers/commit/e789f87) |
| Critical | Readers | Excel reader | Rows whose last column was empty were dropped | Rows silently lost | [9f44820](https://github.com/xandoid/javapeppers/commit/9f44820) |
| Critical | Readers | ExcelEventReader | Race between the reader and its parsing thread | read() hung in about one run in three | [4d116bb](https://github.com/xandoid/javapeppers/commit/4d116bb) |
| Critical | Readers | ExcelEventReader | A workbook that couldn't be opened never signalled the end | read() hung forever | [9f44820](https://github.com/xandoid/javapeppers/commit/9f44820) |
| Critical | Readers | WholeFileReader | Binary mode never signalled the end | Endless zero-filled records | [ab93952](https://github.com/xandoid/javapeppers/commit/ab93952) |
| Critical | Sambal | UtilityGenerator | An unreachable range was redrawn forever | Endless loop, also in SanitizeTransform | [e20a8db](https://github.com/xandoid/javapeppers/commit/e20a8db) |
| Critical 🔒 | Utilities | GetFileList | The file pattern was never stored | SendMail attached every file in the folder | [9f2b7e0](https://github.com/xandoid/javapeppers/commit/9f2b7e0) |
| Critical | Utilities | RecordFile | System.exit(1) on an unreadable file | The whole JVM ended | [9e920e9](https://github.com/xandoid/javapeppers/commit/9e920e9) |
| Critical | Writers | FileRecordWriter | max_rows rotation reopened and truncated the same file | Earlier rows overwritten | [dd676aa](https://github.com/xandoid/javapeppers/commit/dd676aa) |
| High | Core flow | AleppoProcess | Reused the previous record's result when a runnable threw | Failed records counted as successes | [e943824](https://github.com/xandoid/javapeppers/commit/e943824) |
| High | Core flow | ConfigurationLoader | Only four parser classes were recognised | Other parsers silently left out of configs | [d63a0b5](https://github.com/xandoid/javapeppers/commit/d63a0b5) |
| High | Core flow | FlowProcessCheck | checkResults() passed when its SQL failed or there was no connection | Failed checks reported as passed | [801c4ad](https://github.com/xandoid/javapeppers/commit/801c4ad) |
| High | Core flow | RecordConnector | Reported success when minrows wasn't met | Short loads passed | [e943824](https://github.com/xandoid/javapeppers/commit/e943824) |
| High | Database | DBRecordWriter | After reset(), every write failed | Writes failed after a reset | [38adc58](https://github.com/xandoid/javapeppers/commit/38adc58) |
| High | Database | DbAccessManager | The pool handed out connections callers had closed | Failures after any caller closed one | [2abce8f](https://github.com/xandoid/javapeppers/commit/2abce8f) |
| High | Database | XMLDataSourceReader | Values weren't XML-escaped | Malformed XML output | [fb4b2da](https://github.com/xandoid/javapeppers/commit/fb4b2da) |
| High | Messaging | MailWriter | Built every mail from the first record | Every mail had the first record's content | [44bbb2d](https://github.com/xandoid/javapeppers/commit/44bbb2d) |
| High | Messaging | MailWriter | Only the first address was mailed | Other recipients got nothing | [44bbb2d](https://github.com/xandoid/javapeppers/commit/44bbb2d) |
| High 🔒 | Messaging | MqttMuxWriter | Wrote every payload to log.txt in the working directory | Message data copied to an unexpected file | [9382000](https://github.com/xandoid/javapeppers/commit/9382000) |
| High | Messaging | MqttReader, MqttWriter | Null client id when mqtt.client wasn't set | Failed to start in the default setup | [9382000](https://github.com/xandoid/javapeppers/commit/9382000) |
| High | Messaging | SMTPEmailAgent, MailWriter | The mail session was stored in a local variable that hid the field | MailWriter never sent anything | [44bbb2d](https://github.com/xandoid/javapeppers/commit/44bbb2d) |
| High | Parsers & builders | DelimiterParser | CSV quotes were kept in values | Quote characters in loaded data | [25319d3](https://github.com/xandoid/javapeppers/commit/25319d3) |
| High | Parsers & builders | SpecificationBuilder | Wrote a layout the parsers misread | Generated specs unusable | [dea78c7](https://github.com/xandoid/javapeppers/commit/dea78c7) |
| High | Parsers & builders | XMLBuilder | Values weren't escaped | Malformed XML output | [5f15532](https://github.com/xandoid/javapeppers/commit/5f15532) |
| High | Poblano | MqttConnector | Connections stored and looked up under different keys | getConnection() and deleteConnection() never found one | [5d2c97a](https://github.com/xandoid/javapeppers/commit/5d2c97a) |
| High | Poblano | MqttConnector, MqttTaskLauncher | Broker user and password were ignored | Brokers that need a login couldn't be used | [5d2c97a](https://github.com/xandoid/javapeppers/commit/5d2c97a) |
| High | Poblano | MqttFilePublisher | Its publisher thread was never started | Files were never published | [5d2c97a](https://github.com/xandoid/javapeppers/commit/5d2c97a) |
| High | Poblano | MqttTaskLauncher | qos="1" was read as 49 | Tasks rejected by the MQTT client | [5d2c97a](https://github.com/xandoid/javapeppers/commit/5d2c97a) |
| High | Poblano | MqttTaskLauncher | A task naming one broker threw | Such tasks never started | [5d2c97a](https://github.com/xandoid/javapeppers/commit/5d2c97a) |
| High | Poblano | RESTConnection | A POST payload was never sent | Empty request bodies | [46df92c](https://github.com/xandoid/javapeppers/commit/46df92c) |
| High | Poblano | RESTConnection | Read the response only while ready() was true | Slow responses came back empty | [46df92c](https://github.com/xandoid/javapeppers/commit/46df92c) |
| High | Processing | ExecutePreparedStatement | keypfx defaulted to null | Looked up "nulldb.url"; unusable without keypfx | [e789f87](https://github.com/xandoid/javapeppers/commit/e789f87) |
| High | Processing | FieldFrequency | The first value of each field was counted as 0 | Every count one too low | [00ecf08](https://github.com/xandoid/javapeppers/commit/00ecf08) |
| High | Processing | RESTProcess | Field values weren't URL-encoded in request URLs | Requests broken by values containing & = # | [69ee143](https://github.com/xandoid/javapeppers/commit/69ee143) |
| High | Processing | RandomPercentageFilter | A feedback term pulled the pass rate toward 50% | pct=10 passed 42%; 90 or more passed everything | [23f250b](https://github.com/xandoid/javapeppers/commit/23f250b) |
| High | Processing | SOAPHTTPProcess | Forced HTTPS and built a malformed Basic auth header | No SOAP request could be sent | [e789f87](https://github.com/xandoid/javapeppers/commit/e789f87) |
| High 🔒 | Processing | SOAPHTTPProcess | Guessed and set a JVM-wide trust store | Could break HTTPS for the whole process | [c4bb8de](https://github.com/xandoid/javapeppers/commit/c4bb8de) |
| High | Processing | SanitizeTransform | Date bounds a month late; integer minimum ignored | Values outside the intended range | [d40292e](https://github.com/xandoid/javapeppers/commit/d40292e) |
| High | Readers | ExcelEventReader | Without col.list it crashed on full rows; a wide col.maxCol emitted nothing | Crash, or no rows at all | [9f44820](https://github.com/xandoid/javapeppers/commit/9f44820) |
| High | Readers | FileTreeReader | list_dirs never returned directories; list_files=false ended the flow at once | Directories missing; empty runs | [ab93952](https://github.com/xandoid/javapeppers/commit/ab93952) |
| High | Readers | XMLDocReader | read() threw whenever it was set up from a config | Unusable from dataflow configs | [ab93952](https://github.com/xandoid/javapeppers/commit/ab93952) |
| High | Utilities | BuildGroupingTable | Kept state across builds | A second build returned no groups | [9f2b7e0](https://github.com/xandoid/javapeppers/commit/9f2b7e0) |
| High | Utilities | HabaneroMessages | Wrong message bundle name | The first message logged crashed, including "properties file not found" | [e074007](https://github.com/xandoid/javapeppers/commit/e074007) |
| High | Utilities | MiscUtil.mapString | Dropped stray % signs and replaced text that wasn't a token | "50%" became "50" | [9f2b7e0](https://github.com/xandoid/javapeppers/commit/9f2b7e0) |
| High | Utilities | ProcessLauncher (habanero) | The prompted user id was discarded | Login prompt didn't work | [40a66a7](https://github.com/xandoid/javapeppers/commit/40a66a7) |
| High | Writers | FileRecordWriter | With field_delim, a missing field's name was written instead of an empty value | Field names written as data | [393bba9](https://github.com/xandoid/javapeppers/commit/393bba9) |
| High | Writers | SplitFileWriter, GZIPDataFileWriter | Threw without a splits parameter | Plain gzip output unusable from configs | [393bba9](https://github.com/xandoid/javapeppers/commit/393bba9) |
| Medium | Core flow | FlowProcessCheck, FlowProcessStep | Leaked a database connection on every run | Connections ran out in long-running processes | [801c4ad](https://github.com/xandoid/javapeppers/commit/801c4ad) |
| Medium | Core flow | FlowProcessCheck, FlowProcessStep | Threw when db.encrypted.pwd was missing | Crash in configs without the flag | [801c4ad](https://github.com/xandoid/javapeppers/commit/801c4ad) |
| Medium | Core flow | MultiplexConnector | Mismatched source and destination counts started nothing yet returned true | A misconfiguration reported as success | [bc8b125](https://github.com/xandoid/javapeppers/commit/bc8b125) |
| Medium | Core flow | RecordConnector | minrows counted move attempts, not records | 3 records passed minrows=4 | [d016a2f](https://github.com/xandoid/javapeppers/commit/d016a2f) |
| Medium | Database | DBRecordWriter | NullPointerException when the database was unreachable | Crash instead of an error | [38adc58](https://github.com/xandoid/javapeppers/commit/38adc58) |
| Medium | Database | DBRecordWriter | NullPointerException on a field with no matching column | Crash instead of an error naming the field | [38adc58](https://github.com/xandoid/javapeppers/commit/38adc58) |
| Medium | Database | DBRecordWriter | Field-to-column matching was case-sensitive | A field "name" couldn't load column NAME | [d10451c](https://github.com/xandoid/javapeppers/commit/d10451c) |
| Medium | Database | DBSourceReader | Aliased columns had no type metadata | Missing types and an error logged per row | [fb4b2da](https://github.com/xandoid/javapeppers/commit/fb4b2da) |
| Medium | Database | DbAccessManager | NullPointerException without credentials | Crash for databases without a login | [2abce8f](https://github.com/xandoid/javapeppers/commit/2abce8f) |
| Medium | Messaging | KafkaWriter | Threw when settings were missing | Crash instead of an error | [fb550bb](https://github.com/xandoid/javapeppers/commit/fb550bb) |
| Medium | Messaging | MqttPublisherThread | Shutdown flag wasn't volatile | The publisher thread might never stop | [9382000](https://github.com/xandoid/javapeppers/commit/9382000) |
| Medium | Parsers & builders | DDLBuilder | A skipped first field left a leading comma | Invalid DDL | [5f15532](https://github.com/xandoid/javapeppers/commit/5f15532) |
| Medium | Parsers & builders | DelimiterParser | Short lines and trailing empty values threw | Crash on common CSV lines | [25319d3](https://github.com/xandoid/javapeppers/commit/25319d3) |
| Medium | Parsers & builders | FixedFormat, XML and JSON builders | NullPointerException on null values | Crash on nulls | [5f15532](https://github.com/xandoid/javapeppers/commit/5f15532) |
| Medium | Parsers & builders | JSONParser | Threw on numbers and booleans | Crash on typical JSON | [25319d3](https://github.com/xandoid/javapeppers/commit/25319d3) |
| Medium | Parsers & builders | XMLNodeParser | Threw on a node without a name attribute | Crash | [25319d3](https://github.com/xandoid/javapeppers/commit/25319d3) |
| Medium | Poblano | MqttConnector | Returned an unconnected client when the broker was down | Later, less clear failures | [5d2c97a](https://github.com/xandoid/javapeppers/commit/5d2c97a) |
| Medium | Poblano | RESTConnection | Headers sent only on POST; "null:null" Basic auth | Headers missing on GET | [46df92c](https://github.com/xandoid/javapeppers/commit/46df92c) |
| Medium | Poblano | RESTConnection | doRESTRequestBig() threw on an error with no body | Crash on error responses | [46df92c](https://github.com/xandoid/javapeppers/commit/46df92c) |
| Medium 🔒 | Poblano | SendMail (poblano) | Attachments named by their full local path | The sender's folders shown to recipients | [fe43008](https://github.com/xandoid/javapeppers/commit/fe43008) |
| Medium | Poblano | SendMail (poblano) | NullPointerException without mail.subject | Crash | [fe43008](https://github.com/xandoid/javapeppers/commit/fe43008) |
| Medium | Processing | DataValueTransform | A missing table file threw; a failed load reported success | Crash, or silently no translation | [d40292e](https://github.com/xandoid/javapeppers/commit/d40292e) |
| Medium | Processing | EnvironmentVariableLoader | Stored an unset variable as null | Crash | [e789f87](https://github.com/xandoid/javapeppers/commit/e789f87) |
| Medium | Processing | FieldStatistics | Its report writer had no settings | Crash writing the report | [00ecf08](https://github.com/xandoid/javapeppers/commit/00ecf08) |
| Medium | Readers | ExcelReader | Threw on every read without col.list | Crash without col.list | [ab93952](https://github.com/xandoid/javapeppers/commit/ab93952) |
| Medium | Readers | FileTreeReader | Threw without an extensions parameter | Crash in a common setup | [ab93952](https://github.com/xandoid/javapeppers/commit/ab93952) |
| Medium | Readers | WholeFileReader, BlockFileReader | Binary mode reported failure on success and left the file open | Spurious failure; leaked file handle | [ab93952](https://github.com/xandoid/javapeppers/commit/ab93952) |
| Medium | Sambal | CategoryToken | Weights over 1,000 were truncated | Small categories lost; some values null | [a353183](https://github.com/xandoid/javapeppers/commit/a353183) |
| Medium | Sambal | GridGeocodeGenerator | Never marked itself initialized | Never added coordinates | [a353183](https://github.com/xandoid/javapeppers/commit/a353183) |
| Medium | Sambal | TokenField | SHA-256 tokens shared one static digest | Repeated values, or null | [a353183](https://github.com/xandoid/javapeppers/commit/a353183) |
| Medium | Sambal | TokenField | ALPHA_TOKEN had no generator | Always null | [a353183](https://github.com/xandoid/javapeppers/commit/a353183) |
| Medium | Sambal | UtilityGenerator | Timestamps used a 12-hour clock with no AM/PM | 15:30 generated as 03:30 | [a353183](https://github.com/xandoid/javapeppers/commit/a353183) |
| Medium | Utilities | MiscUtil.StringToList | Returned null for no values | Its callers crashed | [9f2b7e0](https://github.com/xandoid/javapeppers/commit/9f2b7e0) |
| Medium | Utilities | MiscUtil.replaceToken | Treated the token and value as regular expressions | Values containing $ threw | [9f2b7e0](https://github.com/xandoid/javapeppers/commit/9f2b7e0) |
| Medium | Writers | FileRecordWriter | chmod ran through one command string; paths with spaces failed silently | Output file permissions not applied | [23657cc](https://github.com/xandoid/javapeppers/commit/23657cc) |
| Medium | Writers | SplitFileWriter | ClassCastException on records already built as text | Crash with text builders | [393bba9](https://github.com/xandoid/javapeppers/commit/393bba9) |
| Low | Poblano | MqttTaskNode | disconnect() acted on clients already disconnected | Errors at shutdown | [5d2c97a](https://github.com/xandoid/javapeppers/commit/5d2c97a) |
| Low | Processing | SOAPHTTPProcess | Logged under the name DBTableCompare | Misleading log entries | [801c4ad](https://github.com/xandoid/javapeppers/commit/801c4ad) |
| Low | Readers | SambalReader | The header named only the first field | Incomplete header row | [ab93952](https://github.com/xandoid/javapeppers/commit/ab93952) |
| Low | Utilities | ProcessLauncher (habanero) | Elapsed time logged wrongly in every range | 30 s logged as "0.0 seconds" | [40a66a7](https://github.com/xandoid/javapeppers/commit/40a66a7) |

</details>
