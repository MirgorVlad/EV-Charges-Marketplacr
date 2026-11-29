package ua.evcharge.agents.a2a;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Agent2Agent protocol (A2A v0.3) objects as JSON: Agent Card, Message with text/data parts,
 * Task with status and artifacts. Transport: JSON-RPC 2.0 over HTTP POST.
 */
public final class A2a {

  public static final String PROTOCOL_VERSION = "0.3.0";
  public static final String CARD_PATH = "/.well-known/agent-card.json";

  // Task states.
  public static final String SUBMITTED = "submitted";
  public static final String WORKING = "working";
  public static final String INPUT_REQUIRED = "input-required";
  public static final String COMPLETED = "completed";
  public static final String CANCELED = "canceled";
  public static final String FAILED = "failed";
  public static final String REJECTED = "rejected";

  public static final Set<String> TERMINAL = Set.of(COMPLETED, CANCELED, FAILED, REJECTED);

  // JSON-RPC and A2A error codes.
  public static final int PARSE_ERROR = -32700;
  public static final int INVALID_REQUEST = -32600;
  public static final int METHOD_NOT_FOUND = -32601;
  public static final int INVALID_PARAMS = -32602;
  public static final int TASK_NOT_FOUND = -32001;
  public static final int TASK_NOT_CANCELABLE = -32002;
  public static final int UNSUPPORTED_OPERATION = -32004;

  public static final ObjectMapper JSON = new ObjectMapper();

  private A2a() {}

  public static String id() {
    return UUID.randomUUID().toString();
  }

  /** Skill entry of an Agent Card. */
  public static ObjectNode skill(String id, String name, String description, List<String> tags,
      List<String> examples) {
    ObjectNode s = JSON.createObjectNode().put("id", id).put("name", name)
        .put("description", description);
    ArrayNode t = s.putArray("tags");
    tags.forEach(t::add);
    ArrayNode e = s.putArray("examples");
    examples.forEach(e::add);
    s.putArray("inputModes").add("text/plain").add("application/json");
    s.putArray("outputModes").add("text/plain").add("application/json");
    return s;
  }

  /** Agent Card: who the agent is, where it listens and what skills it has. */
  public static ObjectNode card(String name, String description, String url, String version,
      List<ObjectNode> skills, boolean apiKeyRequired) {
    ObjectNode c = JSON.createObjectNode();
    c.put("protocolVersion", PROTOCOL_VERSION);
    c.put("name", name);
    c.put("description", description);
    c.put("url", url);
    c.put("preferredTransport", "JSONRPC");
    c.put("version", version);
    c.putObject("provider").put("organization", "EV Charge Marketplace (lab 4)")
        .put("url", url.replaceAll("/a2a$", ""));
    c.putObject("capabilities").put("streaming", false).put("pushNotifications", false)
        .put("stateTransitionHistory", true);
    c.putArray("defaultInputModes").add("text/plain").add("application/json");
    c.putArray("defaultOutputModes").add("text/plain").add("application/json");
    ArrayNode s = c.putArray("skills");
    skills.forEach(s::add);
    if (apiKeyRequired) {
      c.putObject("securitySchemes").putObject("apiKey").put("type", "apiKey")
          .put("in", "header").put("name", "X-API-Key");
      c.putArray("security").addObject().putArray("apiKey");
    }
    return c;
  }

  public static ObjectNode textPart(String text) {
    return JSON.createObjectNode().put("kind", "text").put("text", text);
  }

  public static ObjectNode dataPart(JsonNode data) {
    ObjectNode p = JSON.createObjectNode().put("kind", "data");
    p.set("data", data);
    return p;
  }

  public static ObjectNode message(String role, List<ObjectNode> parts, String contextId,
      String taskId) {
    ObjectNode m = JSON.createObjectNode().put("kind", "message").put("role", role)
        .put("messageId", id());
    ArrayNode p = m.putArray("parts");
    parts.forEach(p::add);
    if (contextId != null) {
      m.put("contextId", contextId);
    }
    if (taskId != null) {
      m.put("taskId", taskId);
    }
    return m;
  }

  public static ObjectNode artifact(String name, String description, List<ObjectNode> parts) {
    ObjectNode a = JSON.createObjectNode().put("artifactId", id()).put("name", name)
        .put("description", description);
    ArrayNode p = a.putArray("parts");
    parts.forEach(p::add);
    return a;
  }

  /** Concatenated text parts of a message. */
  public static String text(JsonNode message) {
    StringBuilder sb = new StringBuilder();
    for (JsonNode p : message.path("parts")) {
      if ("text".equals(p.path("kind").asText())) {
        sb.append(sb.length() == 0 ? "" : "\n").append(p.path("text").asText());
      }
    }
    return sb.toString();
  }

  /** Data parts of a message. */
  public static List<JsonNode> data(JsonNode message) {
    List<JsonNode> out = new ArrayList<>();
    for (JsonNode p : message.path("parts")) {
      if ("data".equals(p.path("kind").asText())) {
        out.add(p.path("data"));
      }
    }
    return out;
  }

  /**
   * Structured skill call {@code {"skill": "...", "arguments": {...}}} from the data parts of the
   * task's user messages (history first, so a continuation of an input-required task adds the
   * missing arguments). Null when no message of the task has a data part.
   */
  public static ObjectNode skillCall(A2aAgent.Incoming in) {
    ObjectNode call = null;
    List<JsonNode> datas = new ArrayList<>();
    for (JsonNode m : in.history()) {
      if ("user".equals(m.path("role").asText())) {
        datas.addAll(data(m));
      }
    }
    datas.addAll(in.data());
    for (JsonNode d : datas) {
      if (!d.isObject()) {
        continue;
      }
      if (call == null) {
        call = JSON.createObjectNode();
        call.putObject("arguments");
      }
      if (d.hasNonNull("skill")) {
        call.put("skill", d.get("skill").asText());
      }
      if (d.path("arguments").isObject()) {
        ((ObjectNode) call.get("arguments")).setAll((ObjectNode) d.get("arguments"));
      }
    }
    return call;
  }

  public static ObjectNode status(String state, ObjectNode agentMessage) {
    ObjectNode s = JSON.createObjectNode().put("state", state)
        .put("timestamp", Instant.now().toString());
    if (agentMessage != null) {
      s.set("message", agentMessage);
    }
    return s;
  }
}
