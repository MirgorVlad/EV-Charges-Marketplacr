package ua.evcharge.agents.a2a;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;

/** What an A2A server needs from an agent: its card and the handling of one message. */
public interface A2aAgent {

  /**
   * One incoming message.
   *
   * @param text text parts of the message
   * @param data data parts (structured skill calls from other agents)
   * @param history earlier messages of the task (for an input-required continuation)
   */
  record Incoming(String text, List<JsonNode> data, String taskId, String contextId,
      ArrayNode history) {}

  /**
   * Result of handling a message.
   *
   * @param state final task state: completed, input-required, rejected or failed
   * @param text agent's reply (status message)
   * @param artifacts outputs of the task (e.g. the booking event it produced)
   */
  record Outcome(String state, String text, List<ObjectNode> artifacts) {

    public static Outcome of(String state, String text) {
      return new Outcome(state, text, List.of());
    }
  }

  /** Agent Card; {@code baseUrl} is where the caller reached this agent. */
  ObjectNode card(String baseUrl);

  Outcome handle(Incoming in);
}
