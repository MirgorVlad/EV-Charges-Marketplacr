package ua.evcharge.booking;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import ua.evcharge.lib.db.Database;

/** Slot reservation of a charger (table {@code bookings}). */
@Table("bookings")
public record Booking(
    @Id UUID id,
    String chargerId,
    String driverId,
    Instant startAt,
    Instant endAt,
    String status,
    BigDecimal quoteTotal,
    String currency,
    String cancelReason,
    Instant createdAt,
    Instant updatedAt) {

  public boolean awaitsPayment() {
    return "Pending".equals(status);
  }

  /** Pending and Confirmed reservations block the slot; Cancelled and Rejected release it. */
  public boolean holdsSlot() {
    return awaitsPayment() || "Confirmed".equals(status);
  }

  /** Copy in the new status; {@code cancelReason} null keeps the current one. */
  public Booking withStatus(String newStatus, String newCancelReason) {
    return new Booking(
        id,
        chargerId,
        driverId,
        startAt,
        endAt,
        newStatus,
        quoteTotal,
        currency,
        newCancelReason != null ? newCancelReason : cancelReason,
        createdAt,
        Database.now());
  }
}
