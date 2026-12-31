package io.github.xandoid.javapeppers.mcp;

import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpServerFeatures.SyncResourceSpecification;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * The MCP server: it offers {@link WorkflowTools} over standard input and
 * output, so the assistant's app starts it and stops it.
 * <p>
 * Its arguments are {@code --package com.example.flows} (repeatable), to offer
 * your own components too.
 */
public final class WorkflowServer {

    private static final String SCHEMA_FOLDER = "/io/github/xandoid/javapeppers/aleppo/process/";

    private WorkflowServer() {
    }

    public static void main(String[] args) {
        // Standard output is for MCP messages alone. Components are created to
        // read their settings, and one that prints would break the connection.
        PrintStream messages = System.out;
        System.setOut(System.err);

        List<String> packages = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--package") && i + 1 < args.length) {
                packages.add(args[++i]);
            } else {
                System.err.println("Usage: java -jar javapeppers-mcp.jar [--package com.example.flows]...");
                System.exit(2);
            }
        }

        WorkflowTools tools = new WorkflowTools(packages);
        McpServer.sync(new StdioServerTransportProvider(McpJsonDefaults.getMapper(), System.in, messages))
                .serverInfo("javapeppers", "2.0-SNAPSHOT")
                .instructions("Write and check javapeppers ETL workflows. Call list_components first: it explains the "
                        + "format and lists the components. Call describe_component for each one you use, then "
                        + "check_workflow, and fix what it finds until there are no problems. This server can't run a "
                        + "workflow: give the finished XML to the user.")
                .capabilities(McpSchema.ServerCapabilities.builder().tools(false).resources(false, false).build())
                .tools(tool("list_components", "List workflow components",
                                "The components a javapeppers workflow can use, by the element each goes in, with their "
                                        + "settings. Without an element, it starts with a guide to the format and an example.",
                                "element", "List only this element's components, such as reader, parser, transform or writer",
                                false, tools::listComponents),
                        tool("describe_component", "Describe a component",
                                "What each of a component's settings does, with its type, default and choices.",
                                "name", "The component's class name, with or without its package",
                                true, tools::describeComponent),
                        tool("check_workflow", "Check a workflow",
                                "Every problem in a workflow, without running it: its structure, component classes and "
                                        + "settings. No file is opened and nothing is connected to.",
                                "xml", "The whole workflow, from <dataflow> to </dataflow>",
                                true, tools::checkWorkflow))
                .resources(resource("javapeppers://guide", "workflow-guide", "How a workflow is put together",
                                "text/markdown", "/workflow-guide.md"),
                        resource("javapeppers://schema/dataflow.xsd", "dataflow.xsd", "The workflow format's XML schema",
                                "application/xml", SCHEMA_FOLDER + "dataflow.xsd"),
                        resource("javapeppers://examples/" + WorkflowTools.EXAMPLE, WorkflowTools.EXAMPLE,
                                "Reads a CSV file and writes each record as a line of JSON",
                                "application/xml", "/examples/" + WorkflowTools.EXAMPLE))
                .build();
        // The transport's threads keep the process running until standard input closes.
    }

    /** A read-only tool that takes one piece of text. */
    private static SyncToolSpecification tool(String name, String title, String description, String argument,
                                              String argumentDescription, boolean required,
                                              Function<String, WorkflowTools.Answer> work) {
        Map<String, Object> schema = Map.of(
                "type", "object",
                "properties", Map.of(argument, Map.of("type", "string", "description", argumentDescription)),
                "required", required ? List.of(argument) : List.of());
        return SyncToolSpecification.builder()
                .tool(McpSchema.Tool.builder(name, schema).title(title).description(description)
                        .annotations(McpSchema.ToolAnnotations.builder().title(title).readOnlyHint(true)
                                .destructiveHint(false).idempotentHint(true).openWorldHint(false).build())
                        .build())
                .callHandler((exchange, request) -> {
                    Map<String, Object> arguments = request.arguments();
                    Object value = arguments == null ? null : arguments.get(argument);
                    WorkflowTools.Answer answer = work.apply(value == null ? null : value.toString());
                    return McpSchema.CallToolResult.builder().addTextContent(answer.text()).isError(answer.error()).build();
                })
                .build();
    }

    private static SyncResourceSpecification resource(String uri, String name, String description, String type, String path) {
        return new SyncResourceSpecification(
                McpSchema.Resource.builder(uri, name).description(description).mimeType(type).build(),
                (exchange, request) -> McpSchema.ReadResourceResult.builder(List.of(
                        McpSchema.TextResourceContents.builder(uri, WorkflowTools.resource(path)).mimeType(type).build()))
                        .build());
    }
}
