package ua.evcharge.booking;

import java.time.Duration;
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
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.Messaging.Envelope;
import ua.evcharge.lib.db.Database;

/**
 * Booking side of the payment saga (choreography).
 *
 * <p>{@code Pending} + {@code booking.created} -> {@code payment.authorized} -> {@code Confirmed},
 * or {@code payment.declined} -> {@code Rejected}. When billing cannot process the booking, the
 * reservation is compensated ({@code Cancelled} + {@code booking.cancelled}) by whichever comes
 * first: the message reaching billing's DLQ, or the saga timeout. The later trigger finds the
 * reservation no longer {@code Pending} and does nothing.
 */
@Component
public class BookingSaga {

  private static final Logger log = LoggerFactory.getLogger("ua.evcharge.booking-service");

  static final String DLQ = "billing.booking-events.dlq";

  private final Database db;
  private final Messaging.Consumers consumers;
  private final Duration timeout;

  public BookingSaga(
      Database db,
      Messaging.Consumers consumers,
      @Value("${booking.saga-timeout:30s}") Duration timeout) {
    this.db = db;
    this.consumers = consumers;
    this.timeout = timeout;
    log.info("saga timeout for Pending reservations: {} s", timeout.toSeconds());
  }

  /** Call inside the transaction that performs the step. */
  public void step(String bookingId, String step, String detail) {
    db.jdbc()
        .sql("INSERT INTO saga_log (booking_id, step, detail) VALUES (?::uuid, ?, ?)")
        .params(bookingId, step, detail)
        .update();
  }

  public Map<String, Object> view(UUID bookingId) {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put(
        "saga_log",
        db
            .jdbc()
            .sql("SELECT at, step, detail FROM saga_log WHERE booking_id = ? ORDER BY id")
            .param(bookingId)
            .query()
            .listOfRows()
            .stream()
            .map(Database::row)
            .toList());
    out.put("outbox", db.outboxRows("booking_id", bookingId.toString()));
    return out;
  }

  @RabbitListener(queues = "booking.payment-events")
  public void onPaymentEvent(Message message) {
    consumers.handle(message, this::handlePayment);
  }

  private void handlePayment(Envelope e) {
    String bookingId = e.str("booking_id");
    Map<String, String[]> transitions =
        Map.of(
            "payment.authorized", new String[] {"Confirmed", "booking.confirmed"},
            "payment.declined", new String[] {"Rejected", "booking.rejected"});
    String[] t = transitions.get(e.type());
    db.tx()
        .executeWithoutResult(
            s -> {
              if (!db.firstTime(e)) {
                log.info("duplicate {} id={} ignored", e.type(), e.messageId());
                return;
              }
              if (t == null) { // payment.voided ends a compensation
                step(bookingId, "received " + e.type(), "amount " + e.data().get("amount"));
                log.info("CONSUME {} for {} (no state change)", e.type(), bookingId);
                return;
              }
              Optional<Map<String, Object>> row =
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
              if (row.isPresent()) {
                Map<String, Object> r = row.get();
                db.addEvent(
                    t[1],
                    Messaging.data(
                        "booking_id",
                        bookingId,
                        "driver_id",
                        r.get("driver_id"),
                        "charger_id",
                        r.get("charger_id"),
                        "reason",
                        e.data().get("reason")));
                step(
                    bookingId,
                    t[0],
                    e.type()
                        + " received; "
                        + t[1]
                        + " -> outbox"
                        + (e.data().get("reason") != null ? "; " + e.data().get("reason") : ""));
              } else {
                // Late verdict: billing releases the hold when it gets booking.cancelled.
                step(
                    bookingId,
                    "ignored " + e.type(),
                    "reservation is already " + currentStatus(bookingId));
              }
              log.info(
                  "CONSUME {} {} -> {}",
                  e.type(),
                  bookingId,
                  row.isPresent() ? t[0] : "ignored (" + currentStatus(bookingId) + ")");
            });
  }

  /** Compensation trigger 1: billing dead-lettered the message after all retries. */
  @RabbitListener(queues = DLQ)
  public void onDeadLetter(Message message) {
    List<Map<String, ?>> death = message.getMessageProperties().getXDeathHeader();
    Map<String, ?> d = death == null || death.isEmpty() ? Map.of() : death.get(0);
    String why = "x-death reason=" + d.get("reason") + ", queue=" + d.get("queue");
    consumers.handle(message, e -> handleDeadLetter(e, why));
  }

  private void handleDeadLetter(Envelope e, String why) {
    String bookingId = e.str("booking_id");
    log.warn("DLQ {} id={} for booking {} ({})", e.type(), e.messageId(), bookingId, why);
    db.tx()
        .executeWithoutResult(
            s -> {
              if (!db.firstTime(e)) {
                return;
              }
              if ("booking.created".equals(e.type())) {
                compensate(
                    bookingId,
                    "DLQ",
                    "billing could not process booking.created, it was dead-lettered ("
                        + why
                        + ")");
              } else {
                // A compensation itself failed: nothing left to roll back automatically.
                step(bookingId, "DLQ " + e.type(), "billing could not process it; " + why);
                log.error("{} for {} is in {}: needs manual action", e.type(), bookingId, DLQ);
              }
            });
  }

  /** Compensation trigger 2: the reservation is still Pending after the saga timeout. */
  @Scheduled(fixedDelay = 1000, initialDelay = 5000)
  public void expirePending() {
    try {
      db.tx()
          .executeWithoutResult(
              s -> {
                List<String> stale =
                    db.jdbc()
                        .sql(
                            "SELECT id FROM bookings WHERE status = 'Pending' AND created_at <"
                                + " now() - ? * interval '1 millisecond' ORDER BY created_at"
                                + " LIMIT 20 FOR UPDATE SKIP LOCKED")
                        .param(timeout.toMillis())
                        .query((rs, n) -> rs.getObject("id", UUID.class).toString())
                        .list();
                for (String id : stale) {
                  compensate(
                      id,
                      "timeout",
                      "saga timeout: no payment verdict within " + timeout.toSeconds() + " s");
                }
              });
    } catch (RuntimeException e) {
      log.error("saga timeout scan failed: {}", Messaging.rootMessage(e));
    }
  }

  /** Pending -> Cancelled + booking.cancelled; a no-op if the reservation is no longer Pending. */
  void compensate(String bookingId, String trigger, String reason) {
    Optional<Map<String, Object>> row =
        db
            .jdbc()
            .sql(
                "UPDATE bookings SET status = 'Cancelled', cancel_reason = ?, updated_at = now()"
                    + " WHERE id = ?::uuid AND status = 'Pending' RETURNING *")
            .params(reason, bookingId)
            .query()
            .listOfRows()
            .stream()
            .findFirst();
    if (row.isEmpty()) {
      step(
          bookingId,
          "compensation by " + trigger + " skipped",
          "reservation is already " + currentStatus(bookingId));
      log.info(
          "COMPENSATE by {} skipped for {}: already {}",
          trigger,
          bookingId,
          currentStatus(bookingId));
      return;
    }
    Map<String, Object> r = row.get();
    db.addEvent(
        "booking.cancelled",
        Messaging.data(
            "booking_id",
            bookingId,
            "driver_id",
            r.get("driver_id"),
            "charger_id",
            r.get("charger_id"),
            "amount",
            ((Number) r.get("quote_total")).doubleValue(),
            "currency",
            r.get("currency"),
            "reason",
            reason));
    step(
        bookingId,
        "Cancelled",
        "compensation by " + trigger + ": " + reason + "; booking.cancelled -> outbox");
    log.warn("COMPENSATE by {}: booking {} Pending -> Cancelled ({})", trigger, bookingId, reason);
  }

  private String currentStatus(String bookingId) {
    return db.jdbc()
        .sql("SELECT status FROM bookings WHERE id = ?::uuid")
        .param(bookingId)
        .query(String.class)
        .optional()
        .orElse("unknown");
  }
}
