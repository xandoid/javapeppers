package io.github.xandoid.javapeppers.mcp;

import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.ServerParameters;
import io.modelcontextprotocol.client.transport.StdioClientTransport;
import io.modelcontextprotocol.json.McpJsonDefaults;
import io.modelcontextprotocol.spec.McpSchema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Starts the packaged jar and talks to it as an assistant's app does. */
class WorkflowServerIT {

    private static McpSyncClient client;

    @BeforeAll
    static void connect() {
        ServerParameters server = ServerParameters.builder(Path.of(System.getProperty("java.home"), "bin", "java").toString())
                .args("-jar", "target/javapeppers-mcp.jar").build();
        client = McpClient.sync(new StdioClientTransport(server, McpJsonDefaults.getMapper()))
                .requestTimeout(Duration.ofSeconds(30)).initializationTimeout(Duration.ofSeconds(30)).build();
        client.initialize();
    }

    @AfterAll
    static void disconnect() {
        client.closeGracefully();
    }

    private static McpSchema.CallToolResult call(String tool, Map<String, Object> arguments) {
        return client.callTool(new McpSchema.CallToolRequest(tool, arguments));
    }

    private static String text(McpSchema.CallToolResult result) {
        return ((McpSchema.TextContent) result.content().get(0)).text();
    }

    @Test
    void offersOnlyReadOnlyTools() {
        var tools = client.listTools().tools();

        assertEquals(Set.of("list_components", "describe_component", "check_workflow"),
                tools.stream().map(McpSchema.Tool::name).collect(Collectors.toSet()));
        assertTrue(tools.stream().allMatch(t -> t.annotations().readOnlyHint()));
    }

    @Test
    void anExampleReadFromTheServerChecksClean() {
        var contents = client.readResource(
                McpSchema.ReadResourceRequest.builder("javapeppers://examples/" + WorkflowTools.EXAMPLE).build()).contents();
        String xml = ((McpSchema.TextResourceContents) contents.get(0)).text();

        McpSchema.CallToolResult result = call("check_workflow", Map.of("xml", xml));

        assertFalse(result.isError());
        assertTrue(text(result).startsWith("No problems found."), text(result));
    }

    @Test
    void everyResourceCanBeRead() {
        for (McpSchema.Resource r : client.listResources().resources()) {
            assertFalse(client.readResource(r).contents().isEmpty(), r.uri());
        }
    }

    @Test
    void listsAndDescribesComponents() {
        assertTrue(text(call("list_components", Map.of())).contains("FileSourceReader"));
        assertTrue(text(call("describe_component", Map.of("name", "KafkaWriter"))).contains("\"settings\""));
        assertTrue(call("describe_component", Map.of("name", "NoSuchThing")).isError());
    }
}
