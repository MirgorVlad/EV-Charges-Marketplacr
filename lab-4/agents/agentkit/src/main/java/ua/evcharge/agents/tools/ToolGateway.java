package ua.evcharge.agents.tools;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ua.evcharge.agents.guard.PromptGuard;
import ua.evcharge.agents.guard.ToolPolicy;

/**
 * The only way tools are executed (by the function-calling loop, the MCP server and the A2A
 * agents). One gateway is one session. Every call goes through the same guardrails:
 *
 * <ol>
 *   <li>the tool exists and is in this session's tool set (least privilege);
 *   <li>rate limit per minute; WRITE tools: read-only mode and the write limit;
 *   <li>arguments match the JSON Schema ({@link ArgValidator});
 *   <li>WRITE tools act only for the allowed drivers;
 *   <li>the result is sanitised against indirect prompt injection, cut to the size limit and
 *       wrapped as {@code untrusted_data}.
 * </ol>
 */
public final class ToolGateway {

  /** Result of one call as it goes back to the model. */
  public record Outcome(
      String tool, JsonNode args, boolean ok, String error, JsonNode result, List<String> flags,
      long millis) {

    /** JSON that becomes the content of the {@code tool} message. */
    public String toModelJson() {
      ObjectNode out = Schema.JSON.createObjectNode();
      out.put("tool", tool);
      out.put("ok", ok);
      if (error != null) {
        out.put("error", error);
      }
      if (result != null) {
        out.set("untrusted_data", result);
      }
      if (!flags.isEmpty()) {
        ArrayNode f = out.putArray("guardrail_flags");
        flags.forEach(f::add);
      }
      return out.toString();
    }
  }

  private static final Logger log = LoggerFactory.getLogger("tools");

  private final Map<String, ToolSpec> tools = new LinkedHashMap<>();
  private final ToolPolicy policy;
  private final PromptGuard guard;
  private final Deque<Long> recentCalls = new ArrayDeque<>();
  private int writes;

  public ToolGateway(List<ToolSpec> tools, ToolPolicy policy, PromptGuard guard) {
    tools.forEach(t -> this.tools.put(t.name(), t));
    this.policy = policy;
    this.guard = guard;
  }

  public List<ToolSpec> tools() {
    return List.copyOf(tools.values());
  }

  public ToolPolicy policy() {
    return policy;
  }

  public synchronized Outcome call(String name, JsonNode args) {
    long t0 = System.currentTimeMillis();
    ToolSpec tool = tools.get(name);
    if (tool == null) {
      return refuse(name, args, "unknown tool '" + name + "'; available: " + tools.keySet(), t0);
    }
    pruneRate(t0);
    if (recentCalls.size() >= policy.maxCallsPerMinute()) {
      return refuse(name, args, "rate limit: " + policy.maxCallsPerMinute() + " calls per minute", t0);
    }
    recentCalls.addLast(t0);
    if (tool.writes() && policy.readOnly()) {
      return refuse(name, args, "this session is read-only", t0);
    }
    if (tool.writes() && writes >= policy.maxWrites()) {
      return refuse(name, args, "write limit reached (" + policy.maxWrites() + " per session)", t0);
    }
    List<String> errors = ArgValidator.validate(tool.schema(), args);
    if (!errors.isEmpty()) {
      return refuse(name, args, "invalid arguments: " + String.join("; ", errors), t0);
    }
    try {
      if (tool.writes() && tool.owner() != null && !policy.allowedDrivers().isEmpty()) {
        String driver = tool.owner().driverOf(args);
        if (driver == null || !policy.allowedDrivers().contains(driver)) {
          return refuse(
              name,
              args,
              "not allowed: this session acts only for " + policy.allowedDrivers()
                  + ", the call acts for " + driver,
              t0);
        }
      }
      if (tool.writes()) {
        writes++;
      }
      JsonNode raw = tool.handler().call(args);
      return shaped(tool, args, raw, t0);
    } catch (ToolSpec.ToolError e) {
      Outcome o = new Outcome(name, args, false, e.getMessage(), null, List.of(),
          System.currentTimeMillis() - t0);
      log.info("TOOL {} {} -> error: {}", name, args, e.getMessage());
      return o;
    }
  }

  /** Sanitise, cut and wrap the raw result. */
  private Outcome shaped(ToolSpec tool, JsonNode args, JsonNode raw, long t0) {
    PromptGuard.Sanitized clean = guard.sanitizeUntrusted(raw.toString());
    List<String> flags = new ArrayList<>(clean.flags());
    String text = clean.text();
    JsonNode result;
    if (text.length() > policy.maxResultChars()) {
      flags.add("result cut from " + text.length() + " to " + policy.maxResultChars() + " chars");
      result = Schema.JSON.getNodeFactory().textNode(text.substring(0, policy.maxResultChars()) + "…");
    } else {
      try {
        result = Schema.JSON.readTree(text);
      } catch (IOException e) {
        result = Schema.JSON.getNodeFactory().textNode(text);
      }
    }
    long ms = System.currentTimeMillis() - t0;
    log.info("TOOL {} {} -> ok in {} ms{}", tool.name(), args, ms, flags.isEmpty() ? "" : " " + flags);
    return new Outcome(tool.name(), args, true, null, result, flags, ms);
  }

  private Outcome refuse(String name, JsonNode args, String why, long t0) {
    log.warn("GUARDRAIL {} {} refused: {}", name, args, why);
    return new Outcome(name, args, false, "guardrail: " + why, null, List.of("refused: " + why),
        System.currentTimeMillis() - t0);
  }

  private void pruneRate(long now) {
    while (!recentCalls.isEmpty() && now - recentCalls.peekFirst() > 60_000) {
      recentCalls.removeFirst();
    }
  }
}
