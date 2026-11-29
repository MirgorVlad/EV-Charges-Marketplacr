package ua.evcharge.booking;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.data.jdbc.core.JdbcAggregateOperations;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import ua.evcharge.lib.DomainException;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.ServiceClient;
import ua.evcharge.lib.ServiceUnavailableException;
import ua.evcharge.lib.db.Database;

/** Slot reservations: checks the charger and price synchronously, then starts the saga. */
@Service
public class BookingService {

  static final String CANCELLED_BY_DRIVER = "cancelled by driver";

  /** A new reservation with the quote it was priced by and the replicas that answered. */
  public record Reservation(
      Booking booking, String eventId, JsonNode quote, Map<String, Object> syncCalls) {}

  /** A booking after a state change and the id of the event it produced. */
  public record Change(Booking booking, String eventId) {}

  private final BookingRepository bookings;
  private final JdbcAggregateOperations aggregates;
  private final BookingSaga saga;
  private final ServiceClient client;
  private final Database db;
  private final TransactionTemplate tx;

  public BookingService(
      BookingRepository bookings,
      JdbcAggregateOperations aggregates,
      BookingSaga saga,
      ServiceClient client,
      Database db,
      TransactionTemplate tx) {
    this.bookings = bookings;
    this.aggregates = aggregates;
    this.saga = saga;
    this.client = client;
    this.db = db;
    this.tx = tx;
  }

  /**
   * Synchronous chain booking -> catalog and booking -> billing (-> catalog), then one local
   * transaction: reservation in Pending + booking.created in the outbox + first saga step. Not
   * {@code @Transactional}: the remote calls must not hold a database connection.
   */
  public Reservation create(
      String chargerId, String driverId, OffsetDateTime startAt, OffsetDateTime endAt) {
    ServiceClient.Response catalog =
        client.get("catalog-service", "/api/chargers/" + chargerId, Map.of());
    if (catalog.status() == 404) {
      throw DomainException.notFound("charger " + chargerId + " not found");
    }
    if (!"Available".equals(catalog.body().path("status").asText())) {
      throw DomainException.conflict("charger " + chargerId + " is out of service");
    }
    ServiceClient.Response billing =
        client.get(
            "billing-service",
            "/api/quotes",
            Map.of(
                "charger_id",
                chargerId,
                "start_at",
                startAt.toString(),
                "end_at",
                endAt.toString()));
    if (billing.status() != 200) {
      throw quoteRefused(billing);
    }
    JsonNode q = billing.body();
    Instant now = Database.now();
    Booking booking =
        new Booking(
            UUID.randomUUID(),
            chargerId,
            driverId,
            startAt.toInstant(),
            endAt.toInstant(),
            "Pending",
            q.get("total").decimalValue(),
            q.get("currency").asText(),
            null,
            now,
            now);
    String eventId = tx.execute(s -> reserve(booking, startAt, endAt, q.get("total").asDouble()));
    return new Reservation(
        booking,
        eventId,
        q,
        Messaging.data(
            "catalog-service",
            catalog.instanceName(),
            "billing-service",
            billing.instanceName(),
            "billing->catalog",
            q.get("catalog_instance").asText()));
  }

  /** Local part of {@link #create}; runs in the caller's transaction. */
  private String reserve(
      Booking booking, OffsetDateTime startAt, OffsetDateTime endAt, double amount) {
    bookings.lockCharger(booking.chargerId());
    bookings
        .findOverlapping(booking.chargerId(), booking.startAt(), booking.endAt())
        .ifPresent(
            clash -> {
              throw DomainException.conflict("slot overlaps booking " + clash.id());
            });
    // insert, not save: the id is assigned here, so save() would UPDATE.
    aggregates.insert(booking);
    String eventId =
        db.addEvent(
            "booking.created",
            Messaging.data(
                "booking_id",
                booking.id().toString(),
                "driver_id",
                booking.driverId(),
                "charger_id",
                booking.chargerId(),
                "start_at",
                startAt.toString(),
                "end_at",
                endAt.toString(),
                "amount",
                amount,
                "currency",
                booking.currency()));
    saga.step(
        booking.id(),
        "Pending",
        "reservation saved; booking.created -> outbox (event " + eventId + ")");
    return eventId;
  }

  @Transactional(readOnly = true)
  public Booking get(UUID id) {
    return bookings
        .findById(id)
        .orElseThrow(() -> DomainException.notFound("booking not found"));
  }

  /** Reservations filtered by driver, charger and status (each filter optional). */
  @Transactional(readOnly = true)
  public List<Booking> search(String driverId, String chargerId, String status, int limit) {
    return bookings.search(driverId, chargerId, status, Math.max(1, Math.min(limit, 50)));
  }

  /** Pending or Confirmed -> Cancelled; billing voids the hold when it gets booking.cancelled. */
  @Transactional
  public Change cancel(UUID id) {
    Booking b =
        bookings
            .findLockedById(id)
            .filter(Booking::holdsSlot)
            .map(active -> bookings.save(active.withStatus("Cancelled", CANCELLED_BY_DRIVER)))
            .orElseThrow(() -> DomainException.conflict("booking not found or already closed"));
    String eventId =
        db.addEvent(
            "booking.cancelled",
            Messaging.data(
                "booking_id",
                id.toString(),
                "driver_id",
                b.driverId(),
                "charger_id",
                b.chargerId(),
                "amount",
                b.quoteTotal().doubleValue(),
                "currency",
                b.currency(),
                "reason",
                CANCELLED_BY_DRIVER));
    saga.step(
        id,
        "Cancelled",
        CANCELLED_BY_DRIVER + "; booking.cancelled -> outbox (event " + eventId + ")");
    return new Change(b, eventId);
  }

  /** Billing refused to quote: 404 and other 4xx are the client's fault, the rest is billing's. */
  private static RuntimeException quoteRefused(ServiceClient.Response billing) {
    String detail = billing.body().path("detail").asText();
    if (billing.status() == 404) {
      return DomainException.notFound(detail);
    }
    if (billing.status() < 500) {
      return DomainException.invalid(detail);
    }
    return new ServiceUnavailableException(
        "billing-service", "HTTP " + billing.status() + " " + detail);
  }
}
