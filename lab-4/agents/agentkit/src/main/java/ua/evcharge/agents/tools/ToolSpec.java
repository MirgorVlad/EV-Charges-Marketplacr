package ua.evcharge.agents.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * One tool: a name, a description for the model, the JSON Schema of the arguments and the code
 * that runs it. The same object becomes an OpenAI-style function definition, an MCP tool and an
 * A2A skill action.
 *
 * @param effect READ tools only query; WRITE tools change state and publish events
 * @param owner for WRITE tools: which driver the call acts for (checked against the allowed
 *     drivers); null when the tool has no owner
 */
public record ToolSpec(
    String name,
    String title,
    String description,
    ObjectNode schema,
    Effect effect,
    Handler handler,
    Owner owner) {

  public enum Effect {
    READ,
    WRITE
  }

  @FunctionalInterface
  public interface Handler {
    /** Returns the result for the model; throw {@link ToolError} for an expected failure. */
    JsonNode call(JsonNode args);
  }

  @FunctionalInterface
  public interface Owner {
    /** Driver the call acts for, or null if unknown. */
    String driverOf(JsonNode args);
  }

  /** A failure the model should see as a tool result ("404 booking not found"), not a crash. */
  public static final class ToolError extends RuntimeException {
    private final transient JsonNode details;

    public ToolError(String message, JsonNode details) {
      super(message);
      this.details = details;
    }

    public JsonNode details() {
      return details;
    }
  }

  public boolean writes() {
    return effect == Effect.WRITE;
  }

  /** {@code {"type":"function","function":{"name","description","parameters"}}}. */
  public ObjectNode openAiDefinition() {
    ObjectNode def = Schema.JSON.createObjectNode().put("type", "function");
    ObjectNode fn = def.putObject("function");
    fn.put("name", name);
    fn.put("description", description);
    fn.set("parameters", schema);
    return def;
  }
}
