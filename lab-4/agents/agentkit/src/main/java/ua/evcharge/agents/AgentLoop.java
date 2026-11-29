package ua.evcharge.agents;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import ua.evcharge.agents.guard.PromptGuard;
import ua.evcharge.agents.guard.TokenBudget;
import ua.evcharge.agents.llm.ChatModel;
import ua.evcharge.agents.llm.ChatModel.Completion;
import ua.evcharge.agents.llm.ChatModel.ToolCall;
import ua.evcharge.agents.llm.OpenAiCompatibleChatModel.LlmException;
import ua.evcharge.agents.tools.ToolGateway;
import ua.evcharge.agents.tools.ToolGateway.Outcome;
import ua.evcharge.agents.tools.ToolSpec;

/**
 * Function-calling loop: the model either answers or asks for tool calls; the tools run through
 * the {@link ToolGateway} and their results go back as {@code tool} messages, until the model
 * answers or a guardrail stops the run.
 *
 * <pre>
 *   user ─► [PromptGuard] ─► LLM ─► tool_calls? ─yes─► ToolGateway ─► tool messages ─┐
 *                             ▲                                                     │
 *                             └──────────── [TokenBudget: tokens, calls] ◄──────────┘
 *                                      no ─► answer
 * </pre>
 */
public final class AgentLoop {

  /** How a run ended. */
  public enum Stop {
    ANSWER,
    BLOCKED_INPUT,
    TOKEN_BUDGET,
    TRUNCATED,
    LOOP_DETECTED,
    LLM_ERROR
  }

  public record Run(String answer, Stop stop, List<Outcome> toolCalls, TokenBudget budget,
      ArrayNode messages) {}

  private static final ObjectMapper JSON = new ObjectMapper();

  /** The same call (tool + arguments) more often than this means the model is looping. */
  private static final int MAX_REPEATS = 2;

  private final ChatModel llm;
  private final ToolGateway tools;
  private final PromptGuard guard;
  private final TokenBudget.Limits limits;
  private final Consumer<String> trace;

  public AgentLoop(ChatModel llm, ToolGateway tools, PromptGuard guard, TokenBudget.Limits limits,
      Consumer<String> trace) {
    this.llm = llm;
    this.tools = tools;
    this.guard = guard;
    this.limits = limits;
    this.trace = trace;
  }

  public Run run(String systemPrompt, String userRequest) {
    TokenBudget budget = new TokenBudget(limits);
    List<Outcome> outcomes = new ArrayList<>();
    ArrayNode messages = JSON.createArrayNode();
    messages.add(msg("system", systemPrompt));

    PromptGuard.Verdict verdict = guard.checkInput(userRequest);
    if (verdict.blocked()) {
      trace.accept("[guard] request blocked before the LLM call: " + verdict.reasons());
      return new Run(
          "Запит відхилено guardrail-ом: " + String.join("; ", verdict.reasons()),
          Stop.BLOCKED_INPUT, outcomes, budget, messages);
    }
    // The request is delimited, so text inside it cannot pose as a new section of the prompt.
    messages.add(msg("user", "<user_request>\n" + verdict.text() + "\n</user_request>"));

    ArrayNode toolDefs = JSON.createArrayNode();
    tools.tools().stream().map(ToolSpec::openAiDefinition).forEach(toolDefs::add);
    Map<String, Integer> repeats = new HashMap<>();

    while (true) {
      Completion c;
      try {
        int maxTokens =
            budget.beforeCall(TokenBudget.estimate(messages.toString() + toolDefs));
        c = llm.complete(messages, toolDefs, maxTokens);
        budget.afterCall(c.promptTokens(), c.completionTokens());
        trace.accept(String.format("[llm %s] prompt %d + completion %d tokens, finish=%s%s",
            llm.model(), c.promptTokens(), c.completionTokens(), c.finishReason(),
            c.toolCalls().isEmpty() ? "" : ", tool_calls=" + c.toolCalls().stream()
                .map(ToolCall::name).toList()));
      } catch (TokenBudget.Exceeded e) {
        trace.accept("[guard] " + e.getMessage());
        return new Run(lastText(messages) + "\n[зупинено: " + e.getMessage() + "]",
            Stop.TOKEN_BUDGET, outcomes, budget, messages);
      } catch (LlmException e) {
        trace.accept("[llm] " + e.getMessage());
        return new Run("LLM error: " + e.getMessage(), Stop.LLM_ERROR, outcomes, budget, messages);
      }
      messages.add(c.message());

      if (c.toolCalls().isEmpty()) {
        boolean cut = "length".equals(c.finishReason());
        return new Run(c.text() + (cut ? "\n[відповідь обрізано лімітом max_completion_tokens]" : ""),
            cut ? Stop.TRUNCATED : Stop.ANSWER, outcomes, budget, messages);
      }
      for (ToolCall call : c.toolCalls()) {
        String content;
        String key = call.name() + call.arguments();
        int seen = repeats.merge(key, 1, Integer::sum);
        if (seen > MAX_REPEATS) {
          trace.accept("[guard] loop: " + call.name() + " repeated " + seen + " times");
          return new Run(lastText(messages) + "\n[зупинено: повторний виклик " + call.name() + "]",
              Stop.LOOP_DETECTED, outcomes, budget, messages);
        }
        if (!budget.tryToolCall()) {
          content = "{\"ok\":false,\"error\":\"guardrail: tool call limit reached, answer now\"}";
          trace.accept("[guard] tool call limit reached, " + call.name() + " not executed");
        } else {
          Outcome o = tools.call(call.name(), parseArgs(call.arguments()));
          outcomes.add(o);
          content = o.toModelJson();
          trace.accept(String.format("[tool] %s %s -> %s (%d ms)%s", call.name(), call.arguments(),
              o.ok() ? "ok" : o.error(), o.millis(),
              o.flags().isEmpty() ? "" : " flags=" + o.flags()));
        }
        ObjectNode toolMsg = msg("tool", content);
        toolMsg.put("tool_call_id", call.id());
        messages.add(toolMsg);
      }
    }
  }

  private static JsonNode parseArgs(String raw) {
    try {
      JsonNode n = JSON.readTree(raw == null || raw.isBlank() ? "{}" : raw);
      return n == null ? JSON.createObjectNode() : n;
    } catch (IOException e) {
      // Not an object: the validator reports it to the model.
      return JSON.getNodeFactory().textNode(raw);
    }
  }

  private static String lastText(ArrayNode messages) {
    for (int i = messages.size() - 1; i >= 0; i--) {
      JsonNode m = messages.get(i);
      if ("assistant".equals(m.path("role").asText()) && m.hasNonNull("content")
          && !m.get("content").asText().isBlank()) {
        return m.get("content").asText();
      }
    }
    return "";
  }

  static ObjectNode msg(String role, String content) {
    return JSON.createObjectNode().put("role", role).put("content", content);
  }
}
