package ua.evcharge.agents.a2a;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;

/**
 * A2A client: discovers an agent by its Agent Card ({@code /.well-known/agent-card.json}) and
 * sends it messages over JSON-RPC ({@code message/send}) to the {@code url} from the card.
 */
public final class A2aClient {

  public static final class A2aException extends RuntimeException {
    public A2aException(String message) {
      super(message);
    }
  }

  private final HttpClient http = HttpClient.newBuilder()
      .connectTimeout(Duration.ofSeconds(5)).build();
  private final String apiKey;
  private final Duration timeout;

  public A2aClient(String apiKey, Duration timeout) {
    this.apiKey = apiKey == null || apiKey.isBlank() ? null : apiKey;
    this.timeout = timeout;
  }

  /** GET {base}/.well-known/agent-card.json. */
  public JsonNode fetchCard(String baseUrl) {
    String url = baseUrl.replaceAll("/+$", "") + A2a.CARD_PATH;
    return parse(exchange(HttpRequest.newBuilder(URI.create(url)).GET()), url);
  }

  /** Skill ids of a card. */
  public static List<String> skills(JsonNode card) {
    return card.path("skills").findValuesAsText("id");
  }

  /**
   * message/send with the given parts; returns the Task (result of the JSON-RPC call).
   *
   * @param taskId continue an input-required task, or null for a new task
   */
  public JsonNode send(JsonNode card, List<ObjectNode> parts, String contextId, String taskId) {
    ObjectNode req = A2a.JSON.createObjectNode().put("jsonrpc", "2.0").put("id", A2a.id())
        .put("method", "message/send");
    ObjectNode params = req.putObject("params");
    params.set("message", A2a.message("user", parts, contextId, taskId));
    params.putObject("configuration").put("blocking", true)
        .putArray("acceptedOutputModes").add("text/plain").add("application/json");
    String url = card.path("url").asText();
    JsonNode res = parse(exchange(HttpRequest.newBuilder(URI.create(url))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(req.toString()))), url);
    if (res.has("error")) {
      throw new A2aException("A2A error " + res.path("error").path("code").asInt() + ": "
          + res.path("error").path("message").asText());
    }
    return res.path("result");
  }

  /** tasks/get. */
  public JsonNode getTask(JsonNode card, String taskId) {
    ObjectNode req = A2a.JSON.createObjectNode().put("jsonrpc", "2.0").put("id", A2a.id())
        .put("method", "tasks/get");
    req.putObject("params").put("id", taskId);
    String url = card.path("url").asText();
    return parse(exchange(HttpRequest.newBuilder(URI.create(url))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(req.toString()))), url);
  }

  private HttpResponse<String> exchange(HttpRequest.Builder b) {
    b.timeout(timeout).header("Accept", "application/json");
    if (apiKey != null) {
      b.header("X-API-Key", apiKey);
    }
    try {
      return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    } catch (IOException e) {
      throw new A2aException("agent unreachable: " + e.getMessage());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new A2aException("interrupted");
    }
  }

  private static JsonNode parse(HttpResponse<String> res, String url) {
    if (res.statusCode() / 100 != 2) {
      throw new A2aException("HTTP " + res.statusCode() + " from " + url + ": " + res.body());
    }
    try {
      return A2a.JSON.readTree(res.body());
    } catch (IOException e) {
      throw new A2aException("not JSON from " + url);
    }
  }
}
