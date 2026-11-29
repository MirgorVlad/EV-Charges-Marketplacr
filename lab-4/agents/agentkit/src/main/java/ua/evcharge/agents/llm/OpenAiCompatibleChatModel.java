package ua.evcharge.agents.llm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/**
 * {@code POST {base}/chat/completions} with {@code tools}. The wire format of OpenAI Chat
 * Completions is also served by Anthropic, Google Gemini, Ollama, OpenRouter and others, so one
 * client covers them; the provider is chosen by environment variables:
 *
 * <pre>
 *   LLM_API_KEY / OPENAI_API_KEY / ANTHROPIC_API_KEY / GEMINI_API_KEY   key (the first one set)
 *   LLM_BASE_URL     default from the key: api.openai.com/v1, api.anthropic.com/v1, ...
 *   LLM_MODEL        default from the key: gpt-4.1-mini, claude-haiku-5-5, gemini-2.5-flash
 *   LLM_TEMPERATURE  optional (reasoning models do not accept it)
 *   LLM_REASONING_EFFORT  optional: low | medium | high, for reasoning models
 * </pre>
 */
public final class OpenAiCompatibleChatModel implements ChatModel {

  public record Config(
      String baseUrl, String apiKey, String model, Double temperature, String reasoningEffort) {

    public boolean configured() {
      return apiKey != null && !apiKey.isBlank() || baseUrl.contains("localhost")
          || baseUrl.contains("ollama");
    }
  }

  private static final ObjectMapper JSON = new ObjectMapper();

  private final Config config;
  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

  public OpenAiCompatibleChatModel(Config config) {
    this.config = config;
  }

  public static Config configFromEnv() {
    Map<String, String> env = System.getenv();
    String key = env.get("LLM_API_KEY");
    String base = "https://api.openai.com/v1";
    String model = "gpt-4.1-mini";
    if (blank(key) && !blank(env.get("OPENAI_API_KEY"))) {
      key = env.get("OPENAI_API_KEY");
    } else if (blank(key) && !blank(env.get("ANTHROPIC_API_KEY"))) {
      key = env.get("ANTHROPIC_API_KEY");
      base = "https://api.anthropic.com/v1";
      model = "claude-haiku-5-5";
    } else if (blank(key) && !blank(env.get("GEMINI_API_KEY"))) {
      key = env.get("GEMINI_API_KEY");
      base = "https://generativelanguage.googleapis.com/v1beta/openai";
      model = "gemini-2.5-flash";
    }
    String t = env.get("LLM_TEMPERATURE");
    // Docker Compose passes unset variables as empty strings: blank means "use the default".
    return new Config(
        (blank(env.get("LLM_BASE_URL")) ? base : env.get("LLM_BASE_URL")).replaceAll("/+$", ""),
        key,
        blank(env.get("LLM_MODEL")) ? model : env.get("LLM_MODEL"),
        blank(t) ? null : Double.parseDouble(t),
        env.get("LLM_REASONING_EFFORT"));
  }

  public Config config() {
    return config;
  }

  @Override
  public String model() {
    return config.model();
  }

  @Override
  public Completion complete(ArrayNode messages, ArrayNode tools, int maxTokens) {
    ObjectNode req = JSON.createObjectNode();
    req.put("model", config.model());
    req.set("messages", messages);
    if (tools != null && !tools.isEmpty()) {
      req.set("tools", tools);
      req.put("tool_choice", "auto");
    }
    // Guardrail: hard cap of the answer length, set by TokenBudget for every call.
    req.put("max_completion_tokens", maxTokens);
    if (config.temperature() != null) {
      req.put("temperature", config.temperature());
    }
    if (!blank(config.reasoningEffort())) {
      req.put("reasoning_effort", config.reasoningEffort());
    }
    HttpRequest.Builder http =
        HttpRequest.newBuilder(URI.create(config.baseUrl() + "/chat/completions"))
            .timeout(Duration.ofSeconds(90))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(req.toString()));
    if (!blank(config.apiKey())) {
      http.header("Authorization", "Bearer " + config.apiKey());
    }
    JsonNode res = send(http.build());
    JsonNode choice = res.path("choices").path(0);
    ObjectNode message = JSON.createObjectNode().put("role", "assistant");
    JsonNode content = choice.path("message").get("content");
    message.set("content", content == null ? JSON.nullNode() : content);
    JsonNode calls = choice.path("message").get("tool_calls");
    if (calls != null && calls.isArray() && !calls.isEmpty()) {
      message.set("tool_calls", calls);
    }
    JsonNode usage = res.path("usage");
    return new Completion(
        message,
        choice.path("finish_reason").asText(""),
        usage.path("prompt_tokens").asInt(0),
        usage.path("completion_tokens").asInt(0));
  }

  private JsonNode send(HttpRequest request) {
    try {
      HttpResponse<String> res = http.send(request, HttpResponse.BodyHandlers.ofString());
      if (res.statusCode() / 100 != 2) {
        throw new LlmException("LLM API HTTP " + res.statusCode() + ": " + clip(res.body()));
      }
      return JSON.readTree(res.body());
    } catch (IOException e) {
      throw new LlmException("LLM API unreachable: " + e.getMessage());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new LlmException("interrupted");
    }
  }

  public static final class LlmException extends RuntimeException {
    public LlmException(String message) {
      super(message);
    }
  }

  private static String clip(String s) {
    return s.length() > 500 ? s.substring(0, 500) + "…" : s;
  }

  private static boolean blank(String s) {
    return s == null || s.isBlank();
  }
}
