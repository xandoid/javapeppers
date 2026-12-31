# The javapeppers MCP server

Lets Claude, or another assistant that speaks [MCP](https://modelcontextprotocol.io),
write dataflow configs and check them. It runs on your computer, started by
the assistant's app, and talks over standard input and output.

**It can't run a workflow.** It has three tools, all read-only:

| Tool | What it does |
|---|---|
| `list_components` | Lists the components by the element each goes in, after a guide to the format and an example |
| `describe_component` | Gives a component's settings, with their types, defaults and choices |
| `check_workflow` | Reports every problem in a config, without opening a file or connecting to anything |

It also offers the guide, `dataflow.xsd` and the example as MCP resources.

## Building

It needs Java 21 and Maven. From the repository root:

```
mvn install
mvn -f mcp/pom.xml verify
```

That makes `mcp/target/javapeppers-mcp.jar`, which needs the `lib` folder
beside it.

## Connecting it

**Claude Code:**

```
claude mcp add javapeppers -- java -jar /path/to/javapeppers/mcp/target/javapeppers-mcp.jar
```

**The Claude desktop app:** add this to `claude_desktop_config.json`, and
restart the app. If it can't find `java`, give its full path.

```json
{
  "mcpServers": {
    "javapeppers": {
      "command": "java",
      "args": ["-jar", "/path/to/javapeppers/mcp/target/javapeppers-mcp.jar"]
    }
  }
}
```

Then ask for a workflow, such as "Write a javapeppers workflow that reads
orders.csv and posts each order to https://example.com/orders".

To offer your own components too, run it with their jar on the class path:

```
java -cp "mcp/target/javapeppers-mcp.jar:my-flows.jar" io.github.xandoid.javapeppers.mcp.WorkflowServer --package com.example.flows
```

## What it guards against

- **Secrets:** `${env:...}` and other references are listed but never looked
  up, so a config can't be used to read an environment variable or a file.
- **Other classes:** checking a config creates its components, so a class
  that isn't in the component catalog is rejected without being created.
- **Stray output:** anything a component prints goes to standard error, as
  standard output carries the MCP messages.
