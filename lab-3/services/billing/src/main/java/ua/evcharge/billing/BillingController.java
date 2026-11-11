package ua.evcharge.billing;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import ua.evcharge.lib.InstanceInfo;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.Messaging.Envelope;
import ua.evcharge.lib.ServiceClient;
import ua.evcharge.lib.db.Database;

/** Pricing and Billing: price quotes (sync) and payment holds (async saga step). */
@RestController
public class BillingController {

  private static final Logger log = LoggerFactory.getLogger("ua.evcharge.billing-service");

  static final double BOOKING_FEE = 15.00;
  /** Share of the rated power a car draws on average. */
  static final double LOAD_FACTOR = 0.6;
  /** Holds above this amount are declined by the payment provider. */
  static final double HOLD_LIMIT = 1500.00;

  private final Database db;
  private final ServiceClient client;
  private final InstanceInfo me;
  private final Messaging.Consumers consumers;
  private final Duration lockTimeout;

  public BillingController(
      Database db,
      ServiceClient client,
      InstanceInfo me,
      Messaging.Consumers consumers,
      @Value("${billing.write-lock-timeout:12s}") Duration lockTimeout) {
    this.db = db;
    this.client = client;
    this.me = me;
    this.consumers = consumers;
    this.lockTimeout = lockTimeout;
  }

  static double round2(double v) {
    return Math.round(v * 100) / 100.0;
  }

  static Map<String, Object> quote(JsonNode charger, OffsetDateTime start, OffsetDateTime end) {
    double hours = Duration.between(start, end).getSeconds() / 3600.0;
    double tariff = charger.get("tariff_per_kwh").asDouble();
    double kwh = round2(charger.get("power_kw").asDouble() * hours * LOAD_FACTOR);
    double energy = round2(kwh * tariff);
    Map<String, Object> q = new LinkedHashMap<>();
    q.put("quote_id", UUID.randomUUID().toString());
    q.put("charger_id", charger.get("id").asText());
    q.put("hours", round2(hours));
    q.put("tariff_per_kwh", tariff);
    q.put("estimated_kwh", kwh);
    q.put("energy_cost", energy);
    q.put("booking_fee", BOOKING_FEE);
    q.put("total", round2(energy + BOOKING_FEE));
    q.put("currency", "UAH");
    q.put("valid_until", OffsetDateTime.now(ZoneOffset.UTC).plusMinutes(10).toString());
    return q;
  }

  @GetMapping("/api/quotes")
  public Map<String, Object> getQuote(
      @RequestParam("charger_id") String chargerId,
      @RequestParam("start_at") String startAt,
      @RequestParam("end_at") String endAt) {
    OffsetDateTime start;
    OffsetDateTime end;
    try {
      start = OffsetDateTime.parse(startAt);
      end = OffsetDateTime.parse(endAt);
    } catch (DateTimeParseException e) {
      throw new ResponseStatusException(
          HttpStatus.UNPROCESSABLE_ENTITY, "bad timestamp: " + e.getParsedString());
    }
    if (!end.isAfter(start)) {
      throw new ResponseStatusException(
          HttpStatus.UNPROCESSABLE_ENTITY, "end_at must be after start_at");
    }
    ServiceClient.Response resp =
        client.get("catalog-service", "/api/chargers/" + chargerId, Map.of());
    if (resp.status() == 404) {
      throw new ResponseStatusException(
          HttpStatus.NOT_FOUND, "charger " + chargerId + " not found");
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    out.put("catalog_instance", resp.instanceName());
    out.putAll(quote(resp.body(), start, end));
    return out;
  }

  @GetMapping("/api/payments")
  public Map<String, Object> payments(
      @RequestParam(name = "booking_id", required = false) UUID bookingId) {
    List<Map<String, Object>> rows =
        (bookingId == null
                ? db.jdbc().sql("SELECT * FROM payments ORDER BY created_at")
                : db.jdbc()
                    .sql("SELECT * FROM payments WHERE booking_id = ?")
                    .param(bookingId))
            .query().listOfRows().stream().map(Database::row).toList();
    return Map.of("instance", me.name(), "items", rows);
  }

  /**
   * Saga step: holds money for a new booking and releases it when the booking is cancelled. Inbox
   * record, payment row and outbox event share one transaction, so a failed attempt leaves no
   * trace. After the last attempt the message goes to the DLQ and booking-service compensates.
   */
  @RabbitListener(queues = "billing.booking-events")
  public void onBookingEvent(Message message) {
    consumers.handle(message, this::handle);
  }

  private void handle(Envelope e) {
    String bookingId = e.str("booking_id");
    db.tx()
        .executeWithoutResult(
            s -> {
              // Fail (and retry) instead of blocking the consumer forever on a lock.
              db.jdbc()
                  .sql("SELECT set_config('lock_timeout', ?, true)")
                  .param(lockTimeout.toMillis() + "ms")
                  .query()
                  .singleRow();
              if (!db.firstTime(e)) {
                log.info("duplicate {} id={} ignored", e.type(), e.messageId());
                return;
              }
              switch (e.type()) {
                case "booking.created" -> hold(e, bookingId);
                case "booking.cancelled" -> release(e, bookingId);
                default -> log.info("CONSUME {} ignored", e.type());
              }
            });
  }

  private void hold(Envelope e, String bookingId) {
    double amount = ((Number) e.data().get("amount")).doubleValue();
    boolean ok = amount <= HOLD_LIMIT;
    String status = ok ? "Authorized" : "Declined";
    String reason = ok ? null : "hold " + amount + " > " + HOLD_LIMIT;
    String paymentId = UUID.randomUUID().toString();
    int inserted =
        db.jdbc()
            .sql(
                "INSERT INTO payments (id, booking_id, driver_id, amount, currency, status,"
                    + " reason) VALUES (?::uuid, ?::uuid, ?, ?, ?, ?, ?) ON CONFLICT"
                    + " (booking_id) DO NOTHING")
            .params(
                paymentId, bookingId, e.str("driver_id"), amount, e.str("currency"), status, reason)
            .update();
    if (inserted == 0) {
      // booking.cancelled was processed first: its tombstone wins and no money is held.
      log.info(
          "CONSUME booking.created {} -> no hold, payment already {}",
          bookingId,
          paymentStatus(bookingId));
      return;
    }
    String event = ok ? "payment.authorized" : "payment.declined";
    db.addEvent(
        event,
        Messaging.data(
            "payment_id",
            paymentId,
            "booking_id",
            bookingId,
            "driver_id",
            e.str("driver_id"),
            "amount",
            amount,
            "reason",
            reason));
    log.info("CONSUME booking.created {} -> {}", bookingId, event);
  }

  /** Compensation: voids the hold; if there is none yet, writes a tombstone so none is placed. */
  private void release(Envelope e, String bookingId) {
    Optional<Map<String, Object>> voided = voidHold(bookingId, e.str("reason"));
    if (voided.isEmpty()) {
      Object amount = e.data().get("amount");
      int tombstone =
          db.jdbc()
              .sql(
                  "INSERT INTO payments (id, booking_id, driver_id, amount, currency, status,"
                      + " reason) VALUES (?::uuid, ?::uuid, ?, ?, ?, 'Voided', ?) ON CONFLICT"
                      + " (booking_id) DO NOTHING")
              .params(
                  UUID.randomUUID().toString(),
                  bookingId,
                  e.str("driver_id"),
                  amount == null ? 0.0 : ((Number) amount).doubleValue(),
                  e.str("currency") == null ? "UAH" : e.str("currency"),
                  "no hold placed; " + e.str("reason"))
              .update();
      if (tombstone == 1) {
        log.info("CONSUME booking.cancelled {} -> no hold to void, tombstone written", bookingId);
        return;
      }
      // A concurrent hold committed while the insert waited on the unique key: void it now.
      voided = voidHold(bookingId, e.str("reason"));
    }
    if (voided.isEmpty()) {
      log.info(
          "CONSUME booking.cancelled {} -> nothing to void (payment {})",
          bookingId,
          paymentStatus(bookingId));
      return;
    }
    Map<String, Object> r = voided.get();
    db.addEvent(
        "payment.voided",
        Messaging.data(
            "payment_id",
            r.get("id").toString(),
            "booking_id",
            bookingId,
            "driver_id",
            e.str("driver_id"),
            "amount",
            ((Number) r.get("amount")).doubleValue()));
    log.info("CONSUME booking.cancelled {} -> hold voided", bookingId);
  }

  private Optional<Map<String, Object>> voidHold(String bookingId, String reason) {
    return db
        .jdbc()
        .sql(
            "UPDATE payments SET status = 'Voided', updated_at = now(), reason = ? WHERE"
                + " booking_id = ?::uuid AND status = 'Authorized' RETURNING id, amount")
        .params(reason, bookingId)
        .query()
        .listOfRows()
        .stream()
        .findFirst();
  }

  private String paymentStatus(String bookingId) {
    return db.jdbc()
        .sql("SELECT status FROM payments WHERE booking_id = ?::uuid")
        .param(bookingId)
        .query(String.class)
        .optional()
        .orElse("none");
  }
}
