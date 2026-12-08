# Examples

Dataflow configs that show how the library is used. Each one is checked on
every build (`ExamplesTest`): it must pass `ConfigurationLoader.check` with no
problems, so a change to the library that would break a real config fails
the build.

Run one from the repository root:

```
mvn -q compile exec:java -Dexec.mainClass=io.github.xandoid.javapeppers.aleppo.process.ProcessLauncher \
    -Dexec.args="examples/csv-to-json-lines.xml"
```

or open it in the config editor (see the main README).

| Config | What it shows |
|---|---|
| [csv-to-json-lines.xml](csv-to-json-lines.xml) | Reads a CSV file ([data/orders.csv](data/orders.csv)) and writes each record as a line of JSON. |

## Adding an example

Old configs go in `incoming/` first. That folder is ignored by git, so
nothing in it can be committed by accident. Configs often hold things that
mustn't be published, and this repository is public. Before a config moves
up into `examples/`:

- passwords and other secrets become `${env:NAME}` or `${file:/path}`
  references (an old base64 "encrypted" password is as readable as plain
  text);
- host names, database URLs, internal paths and customer or company names
  become placeholders (`example.com`, `orders_db`);
- old class names (`com.codeondemand.javapeppers…`) become the new ones;
- any input it reads goes in `data/`, small and made up;
- it gets a line in the table above.
