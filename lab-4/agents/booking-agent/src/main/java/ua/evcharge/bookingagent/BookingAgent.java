package ua.evcharge.bookingagent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ua.evcharge.agents.AgentLoop;
import ua.evcharge.agents.Prompts;
import ua.evcharge.agents.a2a.A2a;
import ua.evcharge.agents.a2a.A2aAgent;
import ua.evcharge.agents.api.EvApi;
import ua.evcharge.agents.guard.PromptGuard;
import ua.evcharge.agents.guard.TokenBudget;
import ua.evcharge.agents.guard.ToolPolicy;
import ua.evcharge.agents.llm.OpenAiCompatibleChatModel;
import ua.evcharge.agents.tools.EvTools;
import ua.evcharge.agents.tools.ToolGateway;

/**
 * Producer of lab 3 (booking-service publishes booking.created / booking.cancelled) as an AI
 * agent. Its skills produce these messages; the produced event comes back as an A2A artifact.
 *
 * <p>Two ways to call a skill:
 *
 * <ul>
 *   <li>structured — a data part {@code {"skill":"create-booking","arguments":{...}}}: no LLM,
 *       the arguments are validated against the tool schema; missing ones give {@code
 *       input-required};
 *   <li>natural language — a text part: the LLM plans the calls with the producer's tools.
 * </ul>
 */
public final class BookingAgent implements A2aAgent {

  private static final Logger log = LoggerFactory.getLogger("agent");

  /** A2A skill id -> tool. */
  static final Map<String, String> SKILL_TOOLS = Map.of(
      "create-booking", "create_booking",
      "cancel-booking", "cancel_booking",
      "booking-status", "get_booking");

  private final EvApi api;
  private final OpenAiCompatibleChatModel llm;
  private final ToolPolicy policy;
  private final PromptGuard guard = new PromptGuard();

  public BookingAgent(EvApi api, OpenAiCompatibleChatModel llm, ToolPolicy policy) {
    this.api = api;
    this.llm = llm;
    this.policy = policy;
  }

  @Override
  public ObjectNode card(String baseUrl) {
    return A2a.card(
        "EV Booking Agent",
        "Producer of the EV charge marketplace (booking-service, lab 3). Reserves and cancels"
            + " charger slots; every change publishes a domain event (booking.created,"
            + " booking.cancelled) that billing consumes. Accepts structured skill calls"
            + " (data part {skill, arguments}) or a request in natural language.",
        baseUrl + "/a2a",
        "1.0.0",
        List.of(
            A2a.skill("create-booking", "Create booking",
                "Reserve a slot. Arguments: charger_id, driver_id, start_at, end_at (ISO-8601)."
                    + " Produces booking.created; returns it as the 'booking-event' artifact.",
                List.of("booking", "producer", "booking.created"),
                List.of("{\"skill\":\"create-booking\",\"arguments\":{\"charger_id\":\"ch-002\","
                    + "\"driver_id\":\"drv-olena\",\"start_at\":\"2026-12-01T18:00:00+02:00\","
                    + "\"end_at\":\"2026-12-01T20:00:00+02:00\"}}",
                    "Забронюй ch-003 для drv-olena завтра з 9:00 до 11:00")),
            A2a.skill("cancel-booking", "Cancel booking",
                "Cancel a Pending/Confirmed booking. Argument: booking_id. Produces"
                    + " booking.cancelled (billing voids the payment hold).",
                List.of("booking", "producer", "booking.cancelled"),
                List.of("{\"skill\":\"cancel-booking\",\"arguments\":{\"booking_id\":\"<uuid>\"}}")),
            A2a.skill("booking-status", "Booking status",
                "Status of a booking with its saga log. Argument: booking_id.",
                List.of("booking", "saga"),
                List.of("{\"skill\":\"booking-status\",\"arguments\":{\"booking_id\":\"<uuid>\"}}"))),
        System.getenv("A2A_API_KEY") != null && !System.getenv("A2A_API_KEY").isBlank());
  }

  @Override
  public Outcome handle(Incoming in) {
    ToolGateway gateway = new ToolGateway(EvTools.only(api, EvTools.PRODUCER), policy, guard);
    ObjectNode call = A2a.skillCall(in);
    if (call != null && call.hasNonNull("skill")) {
      return structured(gateway, call);
    }
    return natural(gateway, in.text());
  }

  /** Data part → one tool call, no LLM. */
  private Outcome structured(ToolGateway gateway, ObjectNode call) {
    String skill = call.get("skill").asText();
    String tool = SKILL_TOOLS.get(skill);
    if (tool == null) {
      return Outcome.of(A2a.REJECTED, "unknown skill '" + skill + "'; skills: "
          + SKILL_TOOLS.keySet());
    }
    ObjectNode args = (ObjectNode) call.get("arguments");
    if ("booking-status".equals(skill)) {
      args.put("include_saga", true);
    }
    ToolGateway.Outcome o = gateway.call(tool, args);
    log.info("SKILL {} {} -> {}", skill, args, o.ok() ? "ok" : o.error());
    if (!o.ok()) {
      if (o.error().contains("missing required argument")) {
        return Outcome.of(A2a.INPUT_REQUIRED, o.error().replace("guardrail: invalid arguments: ",
            "Потрібні аргументи: ") + ". Надішліть їх у цьому ж task (taskId).");
      }
      return Outcome.of(o.error().startsWith("guardrail") ? A2a.REJECTED : A2a.FAILED, o.error());
    }
    List<ObjectNode> artifacts = new ArrayList<>();
    eventArtifact(o).ifPresent(artifacts::add);
    if (artifacts.isEmpty()) {
      artifacts.add(A2a.artifact("booking", "Booking with saga log",
          List.of(A2a.dataPart(o.result()))));
    }
    return new Outcome(A2a.COMPLETED, summary(skill, o.result()), artifacts);
  }

  /** Text → function-calling loop with the producer's tools. */
  private Outcome natural(ToolGateway gateway, String text) {
    // Input guard at the protocol edge: a request from another agent is untrusted as well.
    PromptGuard.Verdict verdict = guard.checkInput(text);
    if (verdict.blocked()) {
      log.warn("GUARDRAIL A2A request rejected: {}", verdict.reasons());
      return Outcome.of(A2a.REJECTED, "guardrail: " + String.join("; ", verdict.reasons()));
    }
    if (!llm.config().configured()) {
      return Outcome.of(A2a.REJECTED, "LLM is not configured on this agent: send a data part"
          + " {\"skill\":..., \"arguments\":{...}} instead of text.");
    }
    AgentLoop.Run run = new AgentLoop(llm, gateway, guard, TokenBudget.Limits.defaults(),
        line -> log.info("{}", line))
        .run(Prompts.forStyle(System.getenv("AGENT_PROMPT_STYLE"), ROLE), text);
    List<ObjectNode> artifacts = new ArrayList<>();
    run.toolCalls().stream().filter(ToolGateway.Outcome::ok)
        .forEach(o -> eventArtifact(o).ifPresent(artifacts::add));
    String state = switch (run.stop()) {
      case ANSWER -> A2a.COMPLETED;
      case BLOCKED_INPUT -> A2a.REJECTED;
      default -> A2a.FAILED;
    };
    return new Outcome(state, run.answer() + "\n(" + run.budget().summary() + ")", artifacts);
  }

  static final String ROLE =
      "You are the EV Booking Agent, the producer of booking events of the EV charge marketplace."
          + " Other agents and people ask you to create, move or cancel bookings. You publish"
          + " events only through create_booking and cancel_booking.";

  /** booking.created / booking.cancelled produced by a write tool, as an artifact. */
  private static java.util.Optional<ObjectNode> eventArtifact(ToolGateway.Outcome o) {
    JsonNode r = o.result();
    if (!r.hasNonNull("event_id")) {
      return java.util.Optional.empty();
    }
    ObjectNode event = A2a.JSON.createObjectNode();
    JsonNode booking = r.has("booking") ? r.get("booking") : r;
    event.put("event_type",
        "create_booking".equals(o.tool()) ? "booking.created" : "booking.cancelled");
    event.put("event_id", r.get("event_id").asText());
    event.put("booking_id", booking.path("id").asText());
    event.put("driver_id", booking.path("driver_id").asText());
    event.put("charger_id", booking.path("charger_id").asText());
    event.put("status", booking.path("status").asText());
    event.set("amount", booking.path("quote_total"));
    event.put("currency", booking.path("currency").asText("UAH"));
    event.put("start_at", booking.path("start_at").asText());
    event.put("end_at", booking.path("end_at").asText());
    return java.util.Optional.of(A2a.artifact("booking-event",
        "Domain event published through the transactional outbox",
        List.of(A2a.dataPart(event))));
  }

  private static String summary(String skill, JsonNode r) {
    JsonNode b = r.has("booking") ? r.get("booking") : r;
    return switch (skill) {
      case "create-booking" -> String.format(
          "Бронювання %s створено: %s, %s %s–%s, %s %s. Подію booking.created (%s) записано в"
              + " outbox; оплату підтвердить billing.", b.path("id").asText(),
          b.path("status").asText(), b.path("charger_id").asText(), b.path("start_at").asText(),
          b.path("end_at").asText(), b.path("quote_total").asText(), b.path("currency").asText(),
          r.path("event_id").asText());
      case "cancel-booking" -> String.format(
          "Бронювання %s скасовано (%s). Подію booking.cancelled (%s) записано в outbox.",
          b.path("id").asText(), b.path("status").asText(), r.path("event_id").asText());
      default -> String.format("Бронювання %s: %s%s", b.path("id").asText(),
          b.path("status").asText(), b.path("cancel_reason").isTextual()
              ? " (" + b.path("cancel_reason").asText() + ")" : "");
    };
  }
}
