package ua.evcharge.billingagent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ua.evcharge.agents.AgentLoop;
import ua.evcharge.agents.Prompts;
import ua.evcharge.agents.a2a.A2a;
import ua.evcharge.agents.a2a.A2aAgent;
import ua.evcharge.agents.a2a.A2aClient;
import ua.evcharge.agents.api.EvApi;
import ua.evcharge.agents.guard.PromptGuard;
import ua.evcharge.agents.guard.TokenBudget;
import ua.evcharge.agents.guard.ToolPolicy;
import ua.evcharge.agents.llm.OpenAiCompatibleChatModel;
import ua.evcharge.agents.tools.ArgValidator;
import ua.evcharge.agents.tools.EvTools;
import ua.evcharge.agents.tools.Schema;
import ua.evcharge.agents.tools.ToolGateway;
import ua.evcharge.agents.tools.ToolSpec;

/**
 * Consumer of lab 3 (billing-service consumes booking events) as an AI agent. It does not create
 * bookings itself: it checks the price, delegates the booking to the EV Booking Agent over A2A
 * (discovered by its Agent Card), consumes the event the producer returns (booking.created) and
 * waits for the payment verdict of billing.
 */
public final class BillingAgent implements A2aAgent {

  private static final Logger log = LoggerFactory.getLogger("agent");

  static final ObjectNode BUDGET_ARGS = Schema.object()
      .required("charger_id", Schema.pattern("Charger id", Schema.CHARGER_ID, 43))
      .required("driver_id", Schema.pattern("Driver id or e-mail", Schema.DRIVER_ID, 64))
      .required("start_at", Schema.dateTime("Slot start"))
      .required("end_at", Schema.dateTime("Slot end"))
      .required("max_total_uah", Schema.number("Budget of the driver, UAH", 1, 100_000))
      .build();

  private final EvApi api;
  private final OpenAiCompatibleChatModel llm;
  private final ToolPolicy policy;
  private final A2aClient a2a;
  private final String producerUrl;
  private final PromptGuard guard = new PromptGuard();

  public BillingAgent(EvApi api, OpenAiCompatibleChatModel llm, ToolPolicy policy, A2aClient a2a,
      String producerUrl) {
    this.api = api;
    this.llm = llm;
    this.policy = policy;
    this.a2a = a2a;
    this.producerUrl = producerUrl;
  }

  @Override
  public ObjectNode card(String baseUrl) {
    return A2a.card(
        "EV Billing Agent",
        "Consumer of the EV charge marketplace (billing-service, lab 3). Books a charger only"
            + " within the driver's budget: checks the quote, delegates the booking to the EV"
            + " Booking Agent over A2A and reports the payment verdict (Authorized / Declined).",
        baseUrl + "/a2a",
        "1.0.0",
        List.of(
            A2a.skill("book-within-budget", "Book within budget",
                "Arguments: charger_id, driver_id, start_at, end_at, max_total_uah. Quote →"
                    + " A2A create-booking on the EV Booking Agent → wait for the payment.",
                List.of("billing", "consumer", "a2a-client"),
                List.of("{\"skill\":\"book-within-budget\",\"arguments\":{\"charger_id\":"
                    + "\"ch-003\",\"driver_id\":\"drv-olena\",\"start_at\":"
                    + "\"2026-12-01T09:00:00+02:00\",\"end_at\":\"2026-12-01T11:00:00+02:00\","
                    + "\"max_total_uah\":300}}",
                    "Забронюй найдешевшу Type2 станцію для drv-olena завтра 9:00–11:00, не"
                        + " дорожче 300 грн")),
            A2a.skill("payment-status", "Payment status",
                "Payment holds of a booking. Argument: booking_id.",
                List.of("billing", "payment"),
                List.of("{\"skill\":\"payment-status\",\"arguments\":{\"booking_id\":\"<uuid>\"}}"))),
        System.getenv("A2A_API_KEY") != null && !System.getenv("A2A_API_KEY").isBlank());
  }

  @Override
  public Outcome handle(Incoming in) {
    ObjectNode call = A2a.skillCall(in);
    if (call != null && call.hasNonNull("skill")) {
      ObjectNode args = (ObjectNode) call.get("arguments");
      return switch (call.get("skill").asText()) {
        case "book-within-budget" -> bookWithinBudget(args);
        case "payment-status" -> paymentStatus(args);
        default -> Outcome.of(A2a.REJECTED, "unknown skill " + call.get("skill"));
      };
    }
    return natural(in.text());
  }

  // ---- structured skills (no LLM) ----

  private Outcome bookWithinBudget(ObjectNode args) {
    List<String> errors = ArgValidator.validate(BUDGET_ARGS, args);
    if (!errors.isEmpty()) {
      boolean missing = errors.stream().anyMatch(e -> e.startsWith("missing"));
      return Outcome.of(missing ? A2a.INPUT_REQUIRED : A2a.REJECTED, String.join("; ", errors));
    }
    ToolGateway tools = gateway();
    ObjectNode quoteArgs = args.deepCopy();
    quoteArgs.remove(List.of("driver_id", "max_total_uah"));
    ToolGateway.Outcome quote = tools.call("get_quote", quoteArgs);
    if (!quote.ok()) {
      return Outcome.of(A2a.FAILED, "quote failed: " + quote.error());
    }
    double total = quote.result().path("total").asDouble();
    double budget = args.get("max_total_uah").asDouble();
    log.info("QUOTE {} {}–{}: {} UAH, budget {} UAH", args.get("charger_id").asText(),
        args.get("start_at").asText(), args.get("end_at").asText(), total, budget);
    if (total > budget) {
      ObjectNode decision = A2a.JSON.createObjectNode().put("decision", "declined_over_budget")
          .put("quote_total", total).put("budget", budget);
      return new Outcome(A2a.COMPLETED, String.format(
          "Не бронюю: ціна %.2f грн перевищує бюджет %.2f грн.", total, budget),
          List.of(A2a.artifact("settlement", "Decision of the billing agent",
              List.of(A2a.dataPart(decision)))));
    }

    // Delegate to the producer over A2A.
    ObjectNode bookingArgs = args.deepCopy();
    bookingArgs.remove("max_total_uah");
    JsonNode task;
    JsonNode event;
    try {
      task = delegate("create-booking", bookingArgs);
      event = producedEvent(task);
    } catch (RuntimeException e) {
      return Outcome.of(A2a.FAILED, "EV Booking Agent: " + e.getMessage());
    }
    if (event == null) {
      return Outcome.of(A2a.FAILED, "EV Booking Agent did not create the booking: "
          + task.path("status").path("state").asText() + " — "
          + A2a.text(task.path("status").path("message")));
    }
    // Consume the produced event: billing authorizes or declines the hold, we wait for it.
    String bookingId = event.path("booking_id").asText();
    JsonNode verdict = waitForPayment(bookingId, 20_000);
    ObjectNode settlement = A2a.JSON.createObjectNode()
        .put("decision", "booked")
        .put("producer_task_id", task.path("id").asText())
        .put("consumed_event", event.path("event_type").asText())
        .put("event_id", event.path("event_id").asText())
        .put("booking_id", bookingId)
        .put("quote_total", total)
        .put("budget", budget);
    settlement.set("payment", verdict.path("payment"));
    settlement.put("booking_status", verdict.path("booking_status").asText());
    return new Outcome(A2a.COMPLETED, String.format(
        "Ціна %.2f грн ≤ бюджет %.2f грн → EV Booking Agent створив бронювання %s (подія %s"
            + " %s). Платіж: %s, бронювання: %s.", total, budget, bookingId,
        event.path("event_type").asText(), event.path("event_id").asText(),
        verdict.path("payment").path("status").asText("ще немає"),
        verdict.path("booking_status").asText()),
        List.of(A2a.artifact("settlement", "Booking delegated over A2A and its payment",
            List.of(A2a.dataPart(settlement)))));
  }

  private Outcome paymentStatus(ObjectNode args) {
    ToolGateway.Outcome o = gateway().call("get_payments", args);
    if (!o.ok()) {
      return Outcome.of(o.error().startsWith("guardrail") ? A2a.REJECTED : A2a.FAILED, o.error());
    }
    return new Outcome(A2a.COMPLETED, "Платежі бронювання: " + o.result().path("items"),
        List.of(A2a.artifact("payments", "Payment holds", List.of(A2a.dataPart(o.result())))));
  }

  // ---- natural language (LLM with an A2A tool) ----

  private Outcome natural(String text) {
    // Input guard at the protocol edge: a request from another agent is untrusted as well.
    PromptGuard.Verdict verdict = guard.checkInput(text);
    if (verdict.blocked()) {
      log.warn("GUARDRAIL A2A request rejected: {}", verdict.reasons());
      return Outcome.of(A2a.REJECTED, "guardrail: " + String.join("; ", verdict.reasons()));
    }
    if (!llm.config().configured()) {
      return Outcome.of(A2a.REJECTED, "LLM is not configured on this agent: send a data part"
          + " {\"skill\":\"book-within-budget\",\"arguments\":{...}}.");
    }
    List<ToolSpec> tools = new ArrayList<>(EvTools.only(api, EvTools.CONSUMER));
    tools.add(delegateTool());
    tools.add(waitTool());
    ToolGateway gateway = new ToolGateway(tools, policy, guard);
    AgentLoop.Run run = new AgentLoop(llm, gateway, guard, TokenBudget.Limits.defaults(),
        line -> log.info("{}", line)).run(Prompts.forStyle(
            System.getenv("AGENT_PROMPT_STYLE"), ROLE), text);
    List<ObjectNode> artifacts = new ArrayList<>();
    for (ToolGateway.Outcome o : run.toolCalls()) {
      if (o.ok() && o.tool().equals("delegate_to_booking_agent")) {
        artifacts.add(A2a.artifact("producer-task", "Task of the EV Booking Agent",
            List.of(A2a.dataPart(o.result()))));
      }
    }
    String state = switch (run.stop()) {
      case ANSWER -> A2a.COMPLETED;
      case BLOCKED_INPUT -> A2a.REJECTED;
      default -> A2a.FAILED;
    };
    return new Outcome(state, run.answer() + "\n(" + run.budget().summary() + ")", artifacts);
  }

  static final String ROLE =
      "You are the EV Billing Agent of the EV charge marketplace. You never book directly: you"
          + " compare quotes (get_quote), and when the price fits the driver's budget you delegate"
          + " the booking to the EV Booking Agent with delegate_to_booking_agent, then call"
          + " wait_for_payment with the booking id from its event and report the verdict.";

  /** A2A call to the producer, offered to the LLM as a tool. */
  private ToolSpec delegateTool() {
    return new ToolSpec("delegate_to_booking_agent", "Delegate to EV Booking Agent",
        "Send a skill call to the EV Booking Agent over A2A. skill=create-booking needs"
            + " charger_id, driver_id, start_at, end_at; skill=cancel-booking needs booking_id."
            + " Returns the produced event (booking.created / booking.cancelled).",
        Schema.object()
            .required("skill", Schema.oneOf("Skill of the booking agent", "create-booking",
                "cancel-booking"))
            .optional("charger_id", Schema.pattern("Charger id", Schema.CHARGER_ID, 43))
            .optional("driver_id", Schema.pattern("Driver id", Schema.DRIVER_ID, 64))
            .optional("start_at", Schema.dateTime("Slot start"))
            .optional("end_at", Schema.dateTime("Slot end"))
            .optional("booking_id", Schema.pattern("Booking id", Schema.UUID, 36))
            .build(),
        ToolSpec.Effect.WRITE,
        args -> {
          ObjectNode a = args.deepCopy();
          String skill = a.remove("skill").asText();
          JsonNode task = delegate(skill, a);
          ObjectNode out = A2a.JSON.createObjectNode()
              .put("task_id", task.path("id").asText())
              .put("state", task.path("status").path("state").asText())
              .put("reply", A2a.text(task.path("status").path("message")));
          JsonNode event = producedEvent(task);
          if (event != null) {
            out.set("event", event);
          }
          return out;
        },
        args -> args.hasNonNull("driver_id") ? args.get("driver_id").asText()
            : api.getBooking(args.path("booking_id").asText()).body().path("driver_id").asText(null));
  }

  private ToolSpec waitTool() {
    return new ToolSpec("wait_for_payment", "Wait for payment verdict",
        "Wait (up to timeout_s) until billing has processed booking.created: returns the payment"
            + " hold (Authorized / Declined) and the booking status.",
        Schema.object()
            .required("booking_id", Schema.pattern("Booking id", Schema.UUID, 36))
            .optional("timeout_s", Schema.integer("Seconds to wait, default 15", 1, 30))
            .build(),
        ToolSpec.Effect.READ,
        args -> waitForPayment(args.get("booking_id").asText(),
            args.path("timeout_s").asInt(15) * 1000L),
        null);
  }

  // ---- A2A and polling ----

  private JsonNode delegate(String skill, ObjectNode arguments) {
    JsonNode card = a2a.fetchCard(producerUrl);
    if (!A2aClient.skills(card).contains(skill)) {
      throw new IllegalStateException(card.path("name").asText() + " has no skill " + skill);
    }
    ObjectNode data = A2a.JSON.createObjectNode().put("skill", skill);
    data.set("arguments", arguments);
    log.info("A2A -> {} ({}) skill={} args={}", card.path("name").asText(),
        card.path("url").asText(), skill, arguments);
    JsonNode task = a2a.send(card, List.of(A2a.dataPart(data)), null, null);
    log.info("A2A <- task {} {}", task.path("id").asText(),
        task.path("status").path("state").asText());
    return task;
  }

  /** The booking-event artifact of a producer task, sanitised like any third-party data. */
  private JsonNode producedEvent(JsonNode task) {
    for (JsonNode a : task.path("artifacts")) {
      if ("booking-event".equals(a.path("name").asText())) {
        try {
          return A2a.JSON.readTree(
              guard.sanitizeUntrusted(a.path("parts").path(0).path("data").toString()).text());
        } catch (java.io.IOException e) {
          return null;
        }
      }
    }
    return null;
  }

  private JsonNode waitForPayment(String bookingId, long timeoutMs) {
    long deadline = System.currentTimeMillis() + timeoutMs;
    ObjectNode out = A2a.JSON.createObjectNode();
    while (true) {
      JsonNode payments = api.payments(bookingId).body().path("items");
      String bookingStatus = api.getBooking(bookingId).body().path("status").asText();
      boolean settled = !"Pending".equals(bookingStatus);
      if (payments.size() > 0) {
        out.set("payment", payments.get(0));
      }
      out.put("booking_status", bookingStatus);
      if (settled && payments.size() > 0 || System.currentTimeMillis() > deadline) {
        out.put("waited_ms", timeoutMs - Math.max(0, deadline - System.currentTimeMillis()));
        log.info("PAYMENT booking={} status={} payment={}", bookingId, bookingStatus,
            out.path("payment").path("status").asText("none"));
        return out;
      }
      try {
        Thread.sleep(500);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return out;
      }
    }
  }

  private ToolGateway gateway() {
    return new ToolGateway(EvTools.only(api, Set.of("get_quote", "get_payments", "get_booking")),
        policy, guard);
  }
}
