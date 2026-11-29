package ua.evcharge.booking;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.Messaging.Envelope;
import ua.evcharge.lib.db.Database;
import ua.evcharge.lib.db.OutboxEvent;

/**
 * Booking side of the payment saga (choreography).
 *
 * <p>{@code Pending} + {@code booking.created} -> {@code payment.authorized} -> {@code Confirmed},
 * or {@code payment.declined} -> {@code Rejected}. When billing cannot process the booking, the
 * reservation is compensated ({@code Cancelled} + {@code booking.cancelled}) by whichever comes
 * first: the message reaching billing's DLQ, or the saga timeout. The later trigger finds the
 * reservation no longer {@code Pending} and does nothing. The triggers live in {@link
 * SagaListener}; every handler here runs in one transaction with its inbox record.
 */
@Service
public class BookingSaga {

  private static final Logger log = LoggerFactory.getLogger("ua.evcharge.booking-service");

  /** Saga log and outbox events of one booking. */
  public record View(List<SagaStep.Entry> sagaLog, List<OutboxEvent.Entry> outbox) {}

  /** Payment verdict -> new booking status and the event that announces it. */
  private record Transition(String status, String event) {}

  private static final Map<String, Transition> VERDICTS =
      Map.of(
          "payment.authorized", new Transition("Confirmed", "booking.confirmed"),
          "payment.declined", new Transition("Rejected", "booking.rejected"));

  private final Database db;
  private final BookingRepository bookings;
  private final SagaLogRepository sagaLog;
  private final Duration timeout;

  public BookingSaga(
      Database db,
      BookingRepository bookings,
      SagaLogRepository sagaLog,
      @Value("${booking.saga-timeout:30s}") Duration timeout) {
    this.db = db;
    this.bookings = bookings;
    this.sagaLog = sagaLog;
    this.timeout = timeout;
    log.info("saga timeout for Pending reservations: {} s", timeout.toSeconds());
  }

  /** Records a step in the transaction that performs it. */
  @Transactional(propagation = Propagation.MANDATORY)
  public void step(UUID bookingId, String step, String detail) {
    sagaLog.save(SagaStep.of(bookingId, step, detail));
  }

  @Transactional(readOnly = true)
  public View view(UUID bookingId) {
    return new View(
        sagaLog.findByBookingIdOrderById(bookingId),
        db.outboxRows("booking_id", bookingId.toString()));
  }

  /** Payment verdict (or payment.voided, which ends a compensation). */
  @Transactional
  public void onPaymentEvent(Envelope e) {
    if (!db.firstTime(e)) {
      log.info("duplicate {} id={} ignored", e.type(), e.messageId());
      return;
    }
    UUID bookingId = UUID.fromString(e.str("booking_id"));
    Transition t = VERDICTS.get(e.type());
    if (t == null) {
      step(bookingId, "received " + e.type(), "amount " + e.data().get("amount"));
      log.info("CONSUME {} for {} (no state change)", e.type(), bookingId);
      return;
    }
    Object reason = e.data().get("reason");
    Optional<Booking> row =
        bookings
            .findLockedById(bookingId)
            .filter(Booking::awaitsPayment)
            .map(b -> bookings.save(b.withStatus(t.status(), null)));
    if (row.isPresent()) {
      Booking b = row.get();
      db.addEvent(
          t.event(),
          Messaging.data(
              "booking_id",
              bookingId.toString(),
              "driver_id",
              b.driverId(),
              "charger_id",
              b.chargerId(),
              "reason",
              reason));
      step(
          bookingId,
          t.status(),
          e.type()
              + " received; "
              + t.event()
              + " -> outbox"
              + (reason != null ? "; " + reason : ""));
    } else {
      // Late verdict: billing releases the hold when it gets booking.cancelled.
      step(bookingId, "ignored " + e.type(), "reservation is already " + currentStatus(bookingId));
    }
    log.info(
        "CONSUME {} {} -> {}",
        e.type(),
        bookingId,
        row.isPresent() ? t.status() : "ignored (" + currentStatus(bookingId) + ")");
  }

  /** Compensation trigger 1: billing dead-lettered a booking event after all retries. */
  @Transactional
  public void onDeadLetter(Envelope e, String why) {
    UUID bookingId = UUID.fromString(e.str("booking_id"));
    log.warn("DLQ {} id={} for booking {} ({})", e.type(), e.messageId(), bookingId, why);
    if (!db.firstTime(e)) {
      return;
    }
    if ("booking.created".equals(e.type())) {
      compensate(
          bookingId,
          "DLQ",
          "billing could not process booking.created, it was dead-lettered (" + why + ")");
    } else {
      // A compensation itself failed: nothing left to roll back automatically.
      step(bookingId, "DLQ " + e.type(), "billing could not process it; " + why);
      log.error("{} for {} is in {}: needs manual action", e.type(), bookingId, SagaListener.DLQ);
    }
  }

  /** Compensation trigger 2: reservations still Pending after the saga timeout. */
  @Transactional
  public void expirePending() {
    for (Booking stale : bookings.lockExpiredPending(timeout.toMillis(), 20)) {
      compensate(
          stale.id(),
          "timeout",
          "saga timeout: no payment verdict within " + timeout.toSeconds() + " s");
    }
  }

  /** Pending -> Cancelled + booking.cancelled; a no-op if the reservation is no longer Pending. */
  private void compensate(UUID bookingId, String trigger, String reason) {
    Optional<Booking> row =
        bookings
            .findLockedById(bookingId)
            .filter(Booking::awaitsPayment)
            .map(b -> bookings.save(b.withStatus("Cancelled", reason)));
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
    Booking b = row.get();
    db.addEvent(
        "booking.cancelled",
        Messaging.data(
            "booking_id",
            bookingId.toString(),
            "driver_id",
            b.driverId(),
            "charger_id",
            b.chargerId(),
            "amount",
            b.quoteTotal().doubleValue(),
            "currency",
            b.currency(),
            "reason",
            reason));
    step(
        bookingId,
        "Cancelled",
        "compensation by " + trigger + ": " + reason + "; booking.cancelled -> outbox");
    log.warn("COMPENSATE by {}: booking {} Pending -> Cancelled ({})", trigger, bookingId, reason);
  }

  private String currentStatus(UUID bookingId) {
    return bookings.findById(bookingId).map(Booking::status).orElse("unknown");
  }
}
