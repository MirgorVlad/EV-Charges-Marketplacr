package ua.evcharge.systemtest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Plain JDK HTTP client with JSON bodies; a failed call has status 0 and an "error" field. */
final class Http {

  static final ObjectMapper JSON = new ObjectMapper();

  private static final HttpClient CLIENT =
      HttpClient.newBuilder()
          .version(HttpClient.Version.HTTP_1_1)
          .connectTimeout(Duration.ofSeconds(5))
          .build();

  private Http() {}

  /**
   * One HTTP exchange: what was sent and what came back.
   *
   * @param body parsed JSON body; {"raw": text} if it was not JSON
   */
  record Resp(
      String method,
      String url,
      Object sentBody,
      int status,
      Map<String, String> headers,
      JsonNode body,
      double millis) {

    /** Replica that answered: every service sets the X-Instance header (e.g. catalog-service-2). */
    String instance() {
      return headers.getOrDefault("x-instance", "-");
    }

    /** Node at a dotted path, e.g. "booking.id" or "items.0.status"; missing node if absent. */
    JsonNode node(String path) {
      JsonNode n = body;
      if (path.isEmpty()) {
        return n;
      }
      for (String key : path.split("\\.")) {
        n = key.matches("\\d+") && n.isArray() ? n.path(Integer.parseInt(key)) : n.path(key);
      }
      return n;
    }

    /** Text at a dotted path; null if missing or JSON null. */
    String text(String path) {
      JsonNode n = node(path);
      return n.isMissingNode() || n.isNull() ? null : n.asText();
    }

    /** Elements of the JSON array at a dotted path ("" for the body itself); empty if no array. */
    List<JsonNode> list(String path) {
      List<JsonNode> out = new ArrayList<>();
      JsonNode n = node(path);
      if (n.isArray()) {
        n.forEach(out::add);
      }
      return out;
    }
  }

  static Resp get(String url) {
    return send("GET", url, null, null, 10);
  }

  static Resp get(String url, double timeoutSec) {
    return send("GET", url, null, null, timeoutSec);
  }

  static Resp post(String url, Object body) {
    return send("POST", url, body, null, 10);
  }

  static Resp post(String url, Object body, double timeoutSec) {
    return send("POST", url, body, null, timeoutSec);
  }

  static Resp patch(String url, Object body) {
    return send("PATCH", url, body, null, 10);
  }

  /** GET with HTTP basic auth (RabbitMQ management API). */
  static Resp getWithLogin(String url, String login, double timeoutSec) {
    String auth = Base64.getEncoder().encodeToString(login.getBytes(StandardCharsets.UTF_8));
    return send("GET", url, null, auth, timeoutSec);
  }

  static String write(Object value) {
    try {
      return JSON.writeValueAsString(value);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Resp send(
      String method, String url, Object body, String basicAuth, double timeoutSec) {
    HttpRequest.Builder request =
        HttpRequest.newBuilder(URI.create(url))
            .timeout(Duration.ofMillis((long) (timeoutSec * 1000)));
    if (body != null) {
      request.header("Content-Type", "application/json");
      request.method(method, HttpRequest.BodyPublishers.ofString(write(body)));
    } else {
      request.method(method, HttpRequest.BodyPublishers.noBody());
    }
    if (basicAuth != null) {
      request.header("Authorization", "Basic " + basicAuth);
    }
    long start = System.nanoTime();
    try {
      HttpResponse<String> response =
          CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofString());
      double millis = (System.nanoTime() - start) / 1e6;
      Map<String, String> headers = new TreeMap<>();
      response.headers().map().forEach((k, v) -> headers.put(k.toLowerCase(), v.get(0)));
      return new Resp(
          method, url, body, response.statusCode(), headers, parse(response.body()), millis);
    } catch (IOException e) {
      double millis = (System.nanoTime() - start) / 1e6;
      return new Resp(method, url, body, 0, Map.of(), error(e), millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return new Resp(method, url, body, 0, Map.of(), error(e), 0);
    }
  }

  private static JsonNode parse(String text) {
    if (text.isEmpty()) {
      return JSON.createObjectNode();
    }
    try {
      return JSON.readTree(text);
    } catch (JsonProcessingException notJson) {
      return JSON.valueToTree(Map.of("raw", text));
    }
  }

  private static JsonNode error(Exception e) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("error", String.valueOf(e));
    return JSON.valueToTree(m);
  }
}
