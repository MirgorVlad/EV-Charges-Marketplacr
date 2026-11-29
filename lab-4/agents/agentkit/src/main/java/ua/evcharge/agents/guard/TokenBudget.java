package ua.evcharge.agents.guard;

/**
 * Guardrail on token spending of one agent run.
 *
 * <ul>
 *   <li>{@code maxTotalTokens}: prompt + completion tokens of all LLM calls of the run, as the API
 *       reports them in {@code usage};
 *   <li>{@code maxTokensPerCall}: {@code max_completion_tokens} of each call, never more than what
 *       is left of the budget;
 *   <li>{@code maxLlmCalls} and {@code maxToolCalls}: stop a model that loops on tools.
 * </ul>
 *
 * Before each call the prompt size is estimated; a call that cannot fit is not sent at all.
 */
public final class TokenBudget {

  public record Limits(int maxTotalTokens, int maxTokensPerCall, int maxLlmCalls, int maxToolCalls) {

    public static Limits defaults() {
      return new Limits(
          env("AGENT_MAX_TOTAL_TOKENS", 20_000),
          env("AGENT_MAX_TOKENS_PER_CALL", 800),
          env("AGENT_MAX_LLM_CALLS", 8),
          env("AGENT_MAX_TOOL_CALLS", 12));
    }

    public Limits withTotal(int total) {
      return new Limits(total, maxTokensPerCall, maxLlmCalls, maxToolCalls);
    }

    private static int env(String name, int fallback) {
      String v = System.getenv(name);
      return v == null || v.isBlank() ? fallback : Integer.parseInt(v.trim());
    }
  }

  /** Thrown when the next call would go over a limit; the run stops with a partial answer. */
  public static final class Exceeded extends RuntimeException {
    public Exceeded(String message) {
      super(message);
    }
  }

  /** Smallest completion worth asking for. */
  private static final int MIN_COMPLETION = 64;

  private final Limits limits;
  private int promptTokens;
  private int completionTokens;
  private int llmCalls;
  private int toolCalls;

  public TokenBudget(Limits limits) {
    this.limits = limits;
  }

  /**
   * Checks the next LLM call and returns its {@code max_completion_tokens}.
   *
   * @param estimatedPromptTokens estimate of the request (messages + tool definitions)
   */
  public int beforeCall(int estimatedPromptTokens) {
    if (llmCalls >= limits.maxLlmCalls()) {
      throw new Exceeded("LLM call limit reached (" + limits.maxLlmCalls() + ")");
    }
    int left = remaining() - estimatedPromptTokens;
    if (left < MIN_COMPLETION) {
      throw new Exceeded(
          "token budget exhausted: "
              + used()
              + " used, next prompt ~"
              + estimatedPromptTokens
              + ", limit "
              + limits.maxTotalTokens());
    }
    return Math.min(limits.maxTokensPerCall(), left);
  }

  public void afterCall(int prompt, int completion) {
    llmCalls++;
    promptTokens += prompt;
    completionTokens += completion;
  }

  /** False once the run made {@code maxToolCalls} tool calls. */
  public boolean tryToolCall() {
    if (toolCalls >= limits.maxToolCalls()) {
      return false;
    }
    toolCalls++;
    return true;
  }

  public int remaining() {
    return limits.maxTotalTokens() - used();
  }

  public int used() {
    return promptTokens + completionTokens;
  }

  public Limits limits() {
    return limits;
  }

  public String summary() {
    return String.format(
        "%d / %d tokens (prompt %d, completion %d), %d LLM call(s), %d tool call(s)",
        used(), limits.maxTotalTokens(), promptTokens, completionTokens, llmCalls, toolCalls);
  }

  /**
   * Rough token count of a JSON request: ~4 characters per token for Latin text and JSON, ~2.5
   * for Cyrillic. Errs on the high side, which is the safe side for a budget.
   */
  public static int estimate(String text) {
    int cyrillic = 0;
    for (int i = 0; i < text.length(); i++) {
      if (Character.UnicodeBlock.of(text.charAt(i)) == Character.UnicodeBlock.CYRILLIC) {
        cyrillic++;
      }
    }
    return (int) Math.ceil((text.length() - cyrillic) / 4.0 + cyrillic / 2.5);
  }
}
