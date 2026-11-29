package ua.evcharge.billing;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.Messaging.Envelope;
import ua.evcharge.lib.db.Database;

/**
 * Billing side of the booking saga: holds money for a new booking and releases it when the booking
 * is cancelled.
 */
@Service
public class PaymentService {

  private static final Logger log = LoggerFactory.getLogger("ua.evcharge.billing-service");

  /** Holds above this amount are declined by the payment provider. */
  static final double HOLD_LIMIT = 1500.00;

  private final PaymentRepository payments;
  private final Database db;
  private final Duration lockTimeout;

  public PaymentService(
      PaymentRepository payments,
      Database db,
      @Value("${billing.write-lock-timeout:12s}") Duration lockTimeout) {
    this.payments = payments;
    this.db = db;
    this.lockTimeout = lockTimeout;
  }

  /** All payments, or the payment of one booking. */
  @Transactional(readOnly = true)
  public List<Payment> list(UUID bookingId) {
    return bookingId == null
        ? payments.findAll(Sort.by("createdAt"))
        : payments.findByBookingId(bookingId);
  }

  /**
   * Handles a booking event. Inbox record, payment row and outbox event share one transaction, so a
   * failed attempt leaves no trace; after the last attempt the message goes to the DLQ and
   * booking-service compensates.
   */
  @Transactional
  public void onBookingEvent(Envelope e) {
    // Fail (and retry) instead of blocking the consumer forever on a lock.
    payments.setLockTimeout(lockTimeout.toMillis() + "ms");
    if (!db.firstTime(e)) {
      log.info("duplicate {} id={} ignored", e.type(), e.messageId());
      return;
    }
    UUID bookingId = UUID.fromString(e.str("booking_id"));
    switch (e.type()) {
      case "booking.created" -> hold(e, bookingId);
      case "booking.cancelled" -> release(e, bookingId);
      default -> log.info("CONSUME {} ignored", e.type());
    }
  }

  private void hold(Envelope e, UUID bookingId) {
    double amount = ((Number) e.data().get("amount")).doubleValue();
    boolean ok = amount <= HOLD_LIMIT;
    String status = ok ? "Authorized" : "Declined";
    String reason = ok ? null : "hold " + amount + " > " + HOLD_LIMIT;
    UUID paymentId = UUID.randomUUID();
    boolean inserted =
        payments.insertIfAbsent(
            paymentId,
            bookingId,
            e.str("driver_id"),
            BigDecimal.valueOf(amount),
            e.str("currency"),
            status,
            reason);
    if (!inserted) {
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
            paymentId.toString(),
            "booking_id",
            bookingId.toString(),
            "driver_id",
            e.str("driver_id"),
            "amount",
            amount,
            "reason",
            reason));
    log.info("CONSUME booking.created {} -> {}", bookingId, event);
  }

  /** Compensation: voids the hold; if there is none yet, writes a tombstone so none is placed. */
  private void release(Envelope e, UUID bookingId) {
    Optional<Payment> voided = payments.voidAuthorized(bookingId, e.str("reason"));
    if (voided.isEmpty()) {
      Object amount = e.data().get("amount");
      boolean tombstone =
          payments.insertIfAbsent(
              UUID.randomUUID(),
              bookingId,
              e.str("driver_id"),
              BigDecimal.valueOf(amount == null ? 0.0 : ((Number) amount).doubleValue()),
              e.str("currency") == null ? "UAH" : e.str("currency"),
              "Voided",
              "no hold placed; " + e.str("reason"));
      if (tombstone) {
        log.info("CONSUME booking.cancelled {} -> no hold to void, tombstone written", bookingId);
        return;
      }
      // A concurrent hold committed while the insert waited on the unique key: void it now.
      voided = payments.voidAuthorized(bookingId, e.str("reason"));
    }
    if (voided.isEmpty()) {
      log.info(
          "CONSUME booking.cancelled {} -> nothing to void (payment {})",
          bookingId,
          paymentStatus(bookingId));
      return;
    }
    Payment p = voided.get();
    db.addEvent(
        "payment.voided",
        Messaging.data(
            "payment_id",
            p.id().toString(),
            "booking_id",
            bookingId.toString(),
            "driver_id",
            e.str("driver_id"),
            "amount",
            p.amount().doubleValue()));
    log.info("CONSUME booking.cancelled {} -> hold voided", bookingId);
  }

  private String paymentStatus(UUID bookingId) {
    return payments.findByBookingId(bookingId).stream()
        .findFirst()
        .map(Payment::status)
        .orElse("none");
  }
}
