package ua.evcharge.agents.guard;

import java.util.Set;

/**
 * What a caller (an LLM run, an MCP session, an A2A agent) may do with the tools.
 *
 * @param readOnly WRITE tools are refused
 * @param allowedDrivers drivers the caller acts for; empty means any driver. Holds even when a
 *     prompt injection convinces the model to act for someone else
 * @param maxWrites WRITE calls per session
 * @param maxCallsPerMinute rate limit of all calls per session
 * @param maxResultChars tool results are cut to this size before they go to the model
 */
public record ToolPolicy(
    boolean readOnly,
    Set<String> allowedDrivers,
    int maxWrites,
    int maxCallsPerMinute,
    int maxResultChars) {

  public static ToolPolicy defaults() {
    return new ToolPolicy(false, Set.of(), 3, 30, 6000);
  }

  public ToolPolicy actingFor(Set<String> drivers) {
    return new ToolPolicy(readOnly, drivers, maxWrites, maxCallsPerMinute, maxResultChars);
  }

  public ToolPolicy withReadOnly(boolean ro) {
    return new ToolPolicy(ro, allowedDrivers, maxWrites, maxCallsPerMinute, maxResultChars);
  }

  public ToolPolicy withMaxWrites(int n) {
    return new ToolPolicy(readOnly, allowedDrivers, n, maxCallsPerMinute, maxResultChars);
  }
}
