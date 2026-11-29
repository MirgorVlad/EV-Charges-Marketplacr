package ua.evcharge.agents.tools;

import static ua.evcharge.agents.tools.Schema.CHARGER_ID;
import static ua.evcharge.agents.tools.Schema.DRIVER_ID;
import static ua.evcharge.agents.tools.Schema.UUID;
import static ua.evcharge.agents.tools.Schema.dateTime;
import static ua.evcharge.agents.tools.Schema.integer;
import static ua.evcharge.agents.tools.Schema.oneOf;
import static ua.evcharge.agents.tools.Schema.pattern;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import ua.evcharge.agents.api.EvApi;
import ua.evcharge.agents.tools.ToolSpec.Effect;
import ua.evcharge.agents.tools.ToolSpec.ToolError;

/** The marketplace REST API as tools: one {@link ToolSpec} per {@link EvApi} call. */
public final class EvTools {

  /** Tools of the booking producer (ЛР3 booking-service). */
  public static final Set<String> PRODUCER =
      Set.of(
          "list_chargers",
          "get_charger",
          "get_quote",
          "find_bookings",
          "get_booking",
          "create_booking",
          "cancel_booking");

  /** Read-only tools of the billing consumer (ЛР3 billing-service). */
  public static final Set<String> CONSUMER =
      Set.of("list_chargers", "get_quote", "get_booking", "get_payments");

  private EvTools() {}

  public static List<ToolSpec> all(EvApi api) {
    return List.of(
        new ToolSpec(
            "list_chargers",
            "List chargers",
            "List charge points of the marketplace with connector type, power (kW), tariff"
                + " (UAH per kWh) and status. Optionally filter by connector type.",
            Schema.object()
                .optional(
                    "connector_type", oneOf("Connector type filter", "Type2", "CCS2", "CHAdeMO"))
                .build(),
            Effect.READ,
            args -> {
              JsonNode items = body(api.listChargers()).path("items");
              String type = text(args, "connector_type");
              return filter(items, c -> type == null || type.equals(c.path("connector_type").asText()));
            },
            null),
        new ToolSpec(
            "get_charger",
            "Get charger",
            "Get one charge point by id.",
            Schema.object()
                .required("charger_id", pattern("Charger id, e.g. ch-002", CHARGER_ID, 43))
                .build(),
            Effect.READ,
            args -> body(api.getCharger(text(args, "charger_id"))),
            null),
        new ToolSpec(
            "get_quote",
            "Get price quote",
            "Price of charging on a charger during a slot: energy (kWh) × tariff + service fee,"
                + " in UAH. Does not reserve anything.",
            slotSchema(false),
            Effect.READ,
            args ->
                body(
                    api.quote(
                        text(args, "charger_id"), text(args, "start_at"), text(args, "end_at"))),
            null),
        new ToolSpec(
            "find_bookings",
            "Find bookings",
            "Search reservations, newest first. Filter by driver id (who created the booking),"
                + " charger id and/or status. Use it to find an existing booking before changing"
                + " it.",
            Schema.object()
                .optional("driver_id", pattern("Driver id or e-mail of the driver", DRIVER_ID, 64))
                .optional("charger_id", pattern("Charger id, e.g. ch-002", CHARGER_ID, 43))
                .optional(
                    "status",
                    oneOf("Booking status", "Pending", "Confirmed", "Rejected", "Cancelled"))
                .optional("limit", integer("Max rows (default 10)", 1, 20))
                .build(),
            Effect.READ,
            args ->
                body(
                    api.searchBookings(
                        text(args, "driver_id"),
                        text(args, "charger_id"),
                        text(args, "status"),
                        args.has("limit") ? args.get("limit").asInt() : 10)),
            null),
        new ToolSpec(
            "get_booking",
            "Get booking",
            "Get a reservation by id. With include_saga=true also returns the saga log (Pending →"
                + " Confirmed/Rejected/Cancelled steps) and the events in its outbox.",
            Schema.object()
                .required("booking_id", pattern("Booking id (UUID)", UUID, 36))
                .optional("include_saga", Schema.bool("Also return saga_log and outbox"))
                .build(),
            Effect.READ,
            args ->
                args.path("include_saga").asBoolean(false)
                    ? body(api.bookingSaga(text(args, "booking_id")))
                    : body(api.getBooking(text(args, "booking_id"))),
            null),
        new ToolSpec(
            "create_booking",
            "Create booking",
            "Reserve a charger slot for a driver (max 8 hours). The booking starts as Pending;"
                + " billing then authorizes the payment and it becomes Confirmed, or Rejected if"
                + " the price exceeds the driver's limit. Publishes booking.created. Fails with"
                + " 409 if the slot overlaps another active booking.",
            slotSchema(true),
            Effect.WRITE,
            args ->
                body(
                    api.createBooking(
                        text(args, "charger_id"),
                        text(args, "driver_id"),
                        text(args, "start_at"),
                        text(args, "end_at"))),
            args -> text(args, "driver_id")),
        new ToolSpec(
            "cancel_booking",
            "Cancel booking",
            "Cancel a Pending or Confirmed booking. Publishes booking.cancelled; billing voids"
                + " the payment hold. Irreversible.",
            Schema.object()
                .required("booking_id", pattern("Booking id (UUID)", UUID, 36))
                .build(),
            Effect.WRITE,
            args -> body(api.cancelBooking(text(args, "booking_id"))),
            args -> body(api.getBooking(text(args, "booking_id"))).path("driver_id").asText(null)),
        new ToolSpec(
            "get_payments",
            "Get payments",
            "Payment holds of a booking: Authorized, Declined (over the limit) or Voided"
                + " (released after cancellation), with amount and reason.",
            Schema.object()
                .required("booking_id", pattern("Booking id (UUID)", UUID, 36))
                .build(),
            Effect.READ,
            args -> body(api.payments(text(args, "booking_id"))),
            null),
        new ToolSpec(
            "recent_notifications",
            "Recent notifications",
            "Latest notifications that notification-service built from domain events.",
            Schema.object().optional("limit", integer("How many (default 10)", 1, 50)).build(),
            Effect.READ,
            args -> body(api.notifications(args.path("limit").asInt(10))),
            null));
  }

  /** Subset of tools by name, in the order of {@link #all}. */
  public static List<ToolSpec> only(EvApi api, Set<String> names) {
    return all(api).stream().filter(t -> names.contains(t.name())).toList();
  }

  private static ObjectNode slotSchema(boolean withDriver) {
    Schema s =
        Schema.object().required("charger_id", pattern("Charger id, e.g. ch-002", CHARGER_ID, 43));
    if (withDriver) {
      s.required("driver_id", pattern("Driver id or e-mail, e.g. drv-olena", DRIVER_ID, 64));
    }
    return s.required("start_at", dateTime("Slot start"))
        .required("end_at", dateTime("Slot end, at most 8 hours after the start"))
        .build();
  }

  /** Body of a successful call without the replica name; a ToolError otherwise. */
  static JsonNode body(EvApi.Result r) {
    if (!r.ok()) {
      String detail = r.body().path("detail").asText(r.body().path("error").asText(""));
      String what = r.status() == 0 ? "API unavailable" : "HTTP " + r.status();
      throw new ToolError(what + (detail.isEmpty() ? "" : ": " + detail), r.body());
    }
    JsonNode b = r.body();
    if (b.isObject()) {
      ((ObjectNode) b).remove("instance");
    }
    return b;
  }

  private static JsonNode filter(JsonNode items, Predicate<JsonNode> keep) {
    ArrayNode out = Schema.JSON.createArrayNode();
    for (JsonNode i : items) {
      if (keep.test(i)) {
        out.add(i);
      }
    }
    return Schema.JSON.createObjectNode().set("items", out);
  }

  static String text(JsonNode args, String field) {
    JsonNode v = args.get(field);
    return v == null || v.isNull() ? null : v.asText();
  }
}
