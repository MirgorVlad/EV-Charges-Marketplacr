package ua.evcharge.agents.llm;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;

/** One chat completion with tools (OpenAI Chat Completions wire format). */
public interface ChatModel {

  /** A function call requested by the model; {@code arguments} is a JSON string. */
  record ToolCall(String id, String name, String arguments) {}

  /**
   * @param message assistant message to append to the history (content and/or tool_calls)
   * @param finishReason "stop", "tool_calls", "length", ...
   */
  record Completion(ObjectNode message, String finishReason, int promptTokens, int completionTokens) {

    public String text() {
      JsonNode c = message.get("content");
      return c == null || c.isNull() ? "" : c.asText();
    }

    public List<ToolCall> toolCalls() {
      List<ToolCall> calls = new ArrayList<>();
      for (JsonNode c : message.path("tool_calls")) {
        JsonNode fn = c.path("function");
        calls.add(new ToolCall(c.path("id").asText(), fn.path("name").asText(),
            fn.path("arguments").asText("{}")));
      }
      return calls;
    }
  }

  Completion complete(ArrayNode messages, ArrayNode tools, int maxTokens);

  /** Model name for logs. */
  String model();
}
