package ua.evcharge.booking;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import ua.evcharge.lib.InstanceInfo;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.Messaging.Envelope;
import ua.evcharge.lib.RuntimeController;
import ua.evcharge.lib.ServiceClient;
import ua.evcharge.lib.db.Database;

/** Booking: slot reservations; checks the charger and price synchronously, then starts the saga. */
@RestController
public class BookingController {

  private static final Logger log = LoggerFactory.getLogger("ua.evcharge.booking-service");

  /** Pending and Confirmed reservations block the slot; Cancelled and Rejected release it. */
  private static final String ACTIVE = "('Pending','Confirmed')";

  record BookingIn(
      @NotBlank String chargerId,
      @NotBlank String driverId,
      @NotNull OffsetDateTime startAt,
      @NotNull OffsetDateTime endAt) {

    @AssertTrue(message = "end_at must be after start_at, and a slot is at most 8 hours")
    boolean isValidSlot() {
      return startAt == null
          || endAt == null
          || endAt.isAfter(startAt)
              && Duration.between(startAt, endAt).compareTo(Duration.ofHours(8)) <= 0;
    }
  }

  private final Database db;
  private final ServiceClient client;
  private final InstanceInfo me;
  private final RuntimeController runtime;
  private final Messaging.Consumers consumers;

  public BookingController(
      Database db,
      ServiceClient client,
      InstanceInfo me,
      RuntimeController runtime,
      Messaging.Consumers consumers) {
    this.db = db;
    this.client = client;
    this.me = me;
    this.runtime = runtime;
    this.consumers = consumers;
  }

  /** Synchronous chain: gateway -> booking -> billing -> catalog. */
  @GetMapping("/api/trace")
  public Map<String, Object> trace(
      HttpServletRequest request, @RequestParam(defaultValue = "hello") String msg) {
    return runtime.trace(request, msg, List.of("billing-service", "catalog-service"));
  }

  @PostMapping("/api/bookings")
  @ResponseStatus(HttpStatus.CREATED)
  public Map<String, Object> create(@Valid @RequestBody BookingIn in) {
    ServiceClient.Response catalog =
        client.get("catalog-service", "/api/chargers/" + in.chargerId(), Map.of());
    if (catalog.status() == 404) {
      throw new ResponseStatusException(
          HttpStatus.NOT_FOUND, "charger " + in.chargerId() + " not found");
    }
    if (!"Available".equals(catalog.body().path("status").asText())) {
      throw new ResponseStatusException(
          HttpStatus.CONFLICT, "charger " + in.chargerId() + " is out of service");
    }
    ServiceClient.Response billing =
        client.get(
            "billing-service",
            "/api/quotes",
            Map.of(
                "charger_id",
                in.chargerId(),
                "start_at",
                in.startAt().toString(),
                "end_at",
                in.endAt().toString()));
    if (billing.status() != 200) {
      throw new ResponseStatusException(
          HttpStatus.valueOf(billing.status()), billing.body().path("detail").asText());
    }
    JsonNode q = billing.body();
    String bookingId = UUID.randomUUID().toString();
    return db.tx()
        .execute(
            s -> {
              // Serialises bookings of one charger across all replicas.
              db.jdbc()
                  .sql("SELECT pg_advisory_xact_lock(hashtext(?))")
                  .param(in.chargerId())
                  .query()
                  .singleRow();
              db
                  .jdbc()
                  .sql(
                      "SELECT id FROM bookings WHERE charger_id = ? AND status IN "
                          + ACTIVE
                          + " AND start_at < ? AND end_at > ?")
                  .params(in.chargerId(), in.endAt(), in.startAt())
                  .query()
                  .listOfRows()
                  .stream()
                  .findFirst()
                  .ifPresent(
                      clash -> {
                        throw new ResponseStatusException(
                            HttpStatus.CONFLICT, "slot overlaps booking " + clash.get("id"));
                      });
              Map<String, Object> row =
                  Database.row(
                      db.jdbc()
                          .sql(
                              "INSERT INTO bookings (id, charger_id, driver_id, start_at, end_at,"
                                  + " status, quote_total, currency) VALUES (?::uuid, ?, ?, ?, ?,"
                                  + " 'Pending', ?, ?) RETURNING *")
                          .params(
                              bookingId,
                              in.chargerId(),
                              in.driverId(),
                              in.startAt(),
                              in.endAt(),
                              q.get("total").asDouble(),
                              q.get("currency").asText())
                          .query()
                          .singleRow());
              String eventId =
                  db.addEvent(
                      "booking.created",
                      Messaging.data(
                          "booking_id",
                          bookingId,
                          "driver_id",
                          in.driverId(),
                          "charger_id",
                          in.chargerId(),
                          "start_at",
                          in.startAt().toString(),
                          "end_at",
                          in.endAt().toString(),
                          "amount",
                          q.get("total").asDouble(),
                          "currency",
                          q.get("currency").asText()));
              Map<String, Object> out = new LinkedHashMap<>();
              out.put("instance", me.name());
              out.put("event_id", eventId);
              out.put(
                  "sync_calls",
                  Messaging.data(
                      "catalog-service",
                      catalog.instanceName(),
                      "billing-service",
                      billing.instanceName(),
                      "billing->catalog",
                      q.get("catalog_instance").asText()));
              out.put("quote", q);
              out.put("booking", row);
              return out;
            });
  }

  @GetMapping("/api/bookings/{id}")
  public Map<String, Object> get(@PathVariable UUID id) {
    Map<String, Object> row =
        db.jdbc().sql("SELECT * FROM bookings WHERE id = ?").param(id).query().listOfRows().stream()
            .findFirst()
            .map(Database::row)
            .orElseThrow(
                () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "booking not found"));
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    out.putAll(row);
    return out;
  }

  @PostMapping("/api/bookings/{id}/cancel")
  public Map<String, Object> cancel(@PathVariable UUID id) {
    return db.tx()
        .execute(
            s -> {
              Map<String, Object> row =
                  db
                      .jdbc()
                      .sql(
                          "UPDATE bookings SET status = 'Cancelled', updated_at = now()"
                              + " WHERE id = ? AND status IN "
                              + ACTIVE
                              + " RETURNING *")
                      .param(id)
                      .query()
                      .listOfRows()
                      .stream()
                      .findFirst()
                      .map(Database::row)
                      .orElseThrow(
                          () ->
                              new ResponseStatusException(
                                  HttpStatus.CONFLICT, "booking not found or already closed"));
              String eventId =
                  db.addEvent(
                      "booking.cancelled",
                      Messaging.data(
                          "booking_id",
                          id.toString(),
                          "driver_id",
                          row.get("driver_id"),
                          "charger_id",
                          row.get("charger_id")));
              Map<String, Object> out = new LinkedHashMap<>();
              out.put("instance", me.name());
              out.put("event_id", eventId);
              out.putAll(row);
              return out;
            });
  }

  /** Billing's verdict moves the reservation to Confirmed or Rejected. */
  @RabbitListener(queues = "booking.payment-events")
  public void onPaymentEvent(Message message) {
    consumers.handle(message, this::handle);
  }

  private void handle(Envelope e) {
    String bookingId = e.str("booking_id");
    Map<String, String[]> transitions =
        Map.of(
            "payment.authorized", new String[] {"Confirmed", "booking.confirmed"},
            "payment.declined", new String[] {"Rejected", "booking.rejected"});
    String[] t = transitions.get(e.type());
    if (t == null) {
      log.info("CONSUME {} for {} (no state change)", e.type(), bookingId);
      return;
    }
    db.tx()
        .executeWithoutResult(
            s -> {
              if (!db.firstTime(e.messageId())) {
                return;
              }
              var row =
                  db
                      .jdbc()
                      .sql(
                          "UPDATE bookings SET status = ?, updated_at = now()"
                              + " WHERE id = ?::uuid AND status = 'Pending' RETURNING *")
                      .params(t[0], bookingId)
                      .query()
                      .listOfRows()
                      .stream()
                      .findFirst();
              row.ifPresent(
                  r ->
                      db.addEvent(
                          t[1],
                          Messaging.data(
                              "booking_id",
                              r.get("id").toString(),
                              "driver_id",
                              r.get("driver_id"),
                              "charger_id",
                              r.get("charger_id"),
                              "reason",
                              e.data().get("reason"))));
              log.info(
                  "CONSUME {} {} -> {}", e.type(), bookingId, row.isPresent() ? t[0] : "ignored");
            });
  }
}
