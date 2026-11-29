package ua.evcharge.agents.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * JSON Schema of tool arguments. The same schema is sent to the LLM (function calling), published
 * by the MCP server ({@code inputSchema}) and enforced by {@link ArgValidator} before a call.
 */
public final class Schema {

  static final ObjectMapper JSON = new ObjectMapper();

  /** Charger id as the catalog validates it: {@code ch-001}. */
  public static final String CHARGER_ID = "^ch-[0-9a-z-]{1,40}$";

  /** Driver id: {@code drv-olena}, or an e-mail such as {@code artem@pm.me}. */
  public static final String DRIVER_ID = "^[A-Za-z0-9][A-Za-z0-9._@+-]{2,63}$";

  /** Booking id: UUID. */
  public static final String UUID =
      "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$";

  private final ObjectNode root = JSON.createObjectNode();
  private final ObjectNode properties = root.putObject("properties");
  private final ArrayNode required = JSON.createArrayNode();

  private Schema() {
    root.put("type", "object");
  }

  public static Schema object() {
    return new Schema();
  }

  public Schema required(String name, ObjectNode property) {
    properties.set(name, property);
    required.add(name);
    return this;
  }

  public Schema optional(String name, ObjectNode property) {
    properties.set(name, property);
    return this;
  }

  /** Unknown arguments are an error: the model cannot smuggle extra fields into a call. */
  public ObjectNode build() {
    if (!required.isEmpty()) {
      root.set("required", required);
    }
    root.put("additionalProperties", false);
    return root;
  }

  public static ObjectNode string(String description) {
    return JSON.createObjectNode().put("type", "string").put("description", description);
  }

  public static ObjectNode pattern(String description, String regex, int maxLength) {
    return string(description).put("pattern", regex).put("maxLength", maxLength);
  }

  public static ObjectNode dateTime(String description) {
    return string(description + " (ISO-8601 with offset, e.g. 2026-12-01T18:00:00+02:00)")
        .put("format", "date-time")
        .put("maxLength", 40);
  }

  public static ObjectNode oneOf(String description, String... values) {
    ObjectNode node = string(description);
    ArrayNode e = node.putArray("enum");
    for (String v : values) {
      e.add(v);
    }
    return node;
  }

  public static ObjectNode integer(String description, int min, int max) {
    return JSON.createObjectNode()
        .put("type", "integer")
        .put("description", description)
        .put("minimum", min)
        .put("maximum", max);
  }

  public static ObjectNode number(String description, double min, double max) {
    return JSON.createObjectNode()
        .put("type", "number")
        .put("description", description)
        .put("minimum", min)
        .put("maximum", max);
  }

  public static ObjectNode bool(String description) {
    return JSON.createObjectNode().put("type", "boolean").put("description", description);
  }
}
