package ua.evcharge.agents.a2a;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JSON-RPC 2.0 endpoint of an A2A agent: {@code message/send}, {@code tasks/get}, {@code
 * tasks/cancel}. Tasks live in memory (bounded). Each call is handled synchronously ({@code
 * blocking}); the card says {@code streaming: false}.
 *
 * <p>Guardrails at the protocol level: request size, number of parts, API key (if configured),
 * no continuation of finished tasks.
 */
public final class A2aServer {

  private static final Logger log = LoggerFactory.getLogger("a2a");

  private static final int MAX_PARTS = 10;
  private static final int MAX_TASKS = 500;

  private final A2aAgent agent;
  private final String apiKey;
  private final Map<String, ObjectNode> tasks =
      new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, ObjectNode> eldest) {
          return size() > MAX_TASKS;
        }
      };

  /** @param apiKey value of X-API-Key that callers must send; null or blank: no key needed */
  public A2aServer(A2aAgent agent, String apiKey) {
    this.agent = agent;
    this.apiKey = apiKey == null || apiKey.isBlank() ? null : apiKey;
  }

  public ObjectNode card(String baseUrl) {
    return agent.card(baseUrl);
  }

  public boolean authorized(String presentedKey) {
    return apiKey == null || apiKey.equals(presentedKey);
  }

  public boolean keyRequired() {
    return apiKey != null;
  }

  /** Maximum JSON-RPC request body. */
  public static final int MAX_REQUEST_BYTES = 64 * 1024;

  /**
   * HTTP entry point (framework-free): size limit, API key, JSON parsing, then {@link #dispatch}.
   *
   * @param presentedKey value of the X-API-Key header, may be null
   */
  public ObjectNode handleHttp(String body, String presentedKey) {
    if (body == null || body.length() > MAX_REQUEST_BYTES) {
      return error(null, A2a.INVALID_REQUEST, "request larger than " + MAX_REQUEST_BYTES + " bytes");
    }
    if (!authorized(presentedKey)) {
      return error(null, A2a.INVALID_REQUEST, "unauthorized: X-API-Key required (see agent card)");
    }
    JsonNode req;
    try {
      req = A2a.JSON.readTree(body);
    } catch (java.io.IOException e) {
      return error(null, A2a.PARSE_ERROR, "invalid JSON");
    }
    return dispatch(req);
  }

  /** Base URL of this agent as the caller reached it (scheme://host[:port]). */
  public static String baseUrl(String scheme, String hostHeader) {
    return scheme + "://" + hostHeader;
  }

  /** Handles one JSON-RPC request body. */
  public ObjectNode dispatch(JsonNode req) {
    JsonNode id = req.path("id");
    if (!"2.0".equals(req.path("jsonrpc").asText()) || !req.path("method").isTextual()) {
      return error(id, A2a.INVALID_REQUEST, "not a JSON-RPC 2.0 request");
    }
    String method = req.get("method").asText();
    JsonNode params = req.path("params");
    try {
      return switch (method) {
        case "message/send" -> result(id, send(params));
        case "tasks/get" -> result(id, get(params));
        case "tasks/cancel" -> result(id, cancel(params));
        case "message/stream", "tasks/resubscribe", "tasks/pushNotificationConfig/set" ->
            error(id, A2a.UNSUPPORTED_OPERATION, method + " is not supported by this agent");
        default -> error(id, A2a.METHOD_NOT_FOUND, "method not found: " + method);
      };
    } catch (RpcError e) {
      return error(id, e.code, e.getMessage());
    }
  }

  private ObjectNode send(JsonNode params) {
    JsonNode message = params.path("message");
    if (!message.isObject() || !"user".equals(message.path("role").asText())) {
      throw new RpcError(A2a.INVALID_PARAMS, "params.message with role 'user' is required");
    }
    JsonNode parts = message.path("parts");
    if (!parts.isArray() || parts.isEmpty() || parts.size() > MAX_PARTS) {
      throw new RpcError(A2a.INVALID_PARAMS, "message needs 1.." + MAX_PARTS + " parts");
    }
    String taskId = message.path("taskId").asText(null);
    ObjectNode task;
    synchronized (tasks) {
      if (taskId != null) {
        task = tasks.get(taskId);
        if (task == null) {
          throw new RpcError(A2a.TASK_NOT_FOUND, "task not found: " + taskId);
        }
        if (A2a.TERMINAL.contains(task.path("status").path("state").asText())) {
          throw new RpcError(A2a.INVALID_PARAMS, "task " + taskId + " is already "
              + task.path("status").path("state").asText());
        }
      } else {
        task = A2a.JSON.createObjectNode().put("kind", "task").put("id", A2a.id())
            .put("contextId", message.path("contextId").asText(A2a.id()));
        task.putArray("history");
        task.putArray("artifacts");
        tasks.put(task.get("id").asText(), task);
      }
    }
    String tid = task.get("id").asText();
    String contextId = task.get("contextId").asText();
    ObjectNode userMsg = message.deepCopy();
    userMsg.put("taskId", tid).put("contextId", contextId);
    ArrayNode history = (ArrayNode) task.get("history");
    ArrayNode earlier = history.deepCopy();
    history.add(userMsg);
    task.set("status", A2a.status(A2a.WORKING, null));
    log.info("A2A message/send task={} context={} text=\"{}\" data={}", tid, contextId,
        clip(A2a.text(message)), A2a.data(message));

    A2aAgent.Outcome out;
    try {
      out = agent.handle(new A2aAgent.Incoming(A2a.text(message), A2a.data(message), tid,
          contextId, earlier));
    } catch (RuntimeException e) {
      log.error("A2A task {} failed", tid, e);
      out = A2aAgent.Outcome.of(A2a.FAILED, "agent error: " + e.getMessage());
    }
    ObjectNode reply = A2a.message("agent", List.of(A2a.textPart(out.text())), contextId, tid);
    history.add(reply);
    ArrayNode artifacts = (ArrayNode) task.get("artifacts");
    out.artifacts().forEach(artifacts::add);
    task.set("status", A2a.status(out.state(), reply));
    log.info("A2A task={} -> {} ({} artifact(s))", tid, out.state(), out.artifacts().size());
    return task;
  }

  private ObjectNode get(JsonNode params) {
    ObjectNode task = find(params);
    int historyLength = params.path("historyLength").asInt(-1);
    if (historyLength < 0) {
      return task;
    }
    ObjectNode copy = task.deepCopy();
    ArrayNode h = (ArrayNode) copy.get("history");
    List<JsonNode> keep = new ArrayList<>();
    h.forEach(keep::add);
    h.removeAll();
    keep.subList(Math.max(0, keep.size() - historyLength), keep.size()).forEach(h::add);
    return copy;
  }

  private ObjectNode cancel(JsonNode params) {
    ObjectNode task = find(params);
    String state = task.path("status").path("state").asText();
    if (A2a.TERMINAL.contains(state)) {
      throw new RpcError(A2a.TASK_NOT_CANCELABLE, "task is already " + state);
    }
    task.set("status", A2a.status(A2a.CANCELED, null));
    return task;
  }

  private ObjectNode find(JsonNode params) {
    String id = params.path("id").asText("");
    synchronized (tasks) {
      ObjectNode task = tasks.get(id);
      if (task == null) {
        throw new RpcError(A2a.TASK_NOT_FOUND, "task not found: " + id);
      }
      return task;
    }
  }

  private static ObjectNode result(JsonNode id, JsonNode result) {
    ObjectNode r = A2a.JSON.createObjectNode().put("jsonrpc", "2.0");
    r.set("id", id.isMissingNode() ? A2a.JSON.nullNode() : id);
    r.set("result", result);
    return r;
  }

  public static ObjectNode error(JsonNode id, int code, String message) {
    ObjectNode r = A2a.JSON.createObjectNode().put("jsonrpc", "2.0");
    r.set("id", id == null || id.isMissingNode() ? A2a.JSON.nullNode() : id);
    r.putObject("error").put("code", code).put("message", message);
    return r;
  }

  private static String clip(String s) {
    return s.length() > 120 ? s.substring(0, 120) + "…" : s;
  }

  static final class RpcError extends RuntimeException {
    final int code;

    RpcError(int code, String message) {
      super(message);
      this.code = code;
    }
  }
}
