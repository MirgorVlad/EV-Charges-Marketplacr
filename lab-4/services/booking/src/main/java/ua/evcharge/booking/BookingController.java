package ua.evcharge.booking;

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
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import ua.evcharge.lib.InstanceInfo;
import ua.evcharge.lib.RuntimeController;
import ua.evcharge.lib.db.Database;

/** Booking HTTP API: slot reservations and their saga. */
@RestController
public class BookingController {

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

  private final BookingService bookings;
  private final BookingSaga saga;
  private final Database db;
  private final InstanceInfo me;
  private final RuntimeController runtime;

  public BookingController(
      BookingService bookings,
      BookingSaga saga,
      Database db,
      InstanceInfo me,
      RuntimeController runtime) {
    this.bookings = bookings;
    this.saga = saga;
    this.db = db;
    this.me = me;
    this.runtime = runtime;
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
    BookingService.Reservation r =
        bookings.create(in.chargerId(), in.driverId(), in.startAt(), in.endAt());
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    out.put("event_id", r.eventId());
    out.put("sync_calls", r.syncCalls());
    out.put("quote", r.quote());
    out.put("booking", r.booking());
    return out;
  }

  /** GET /api/bookings?driver_id=&charger_id=&status=&limit=: search used by the AI agents. */
  @GetMapping("/api/bookings")
  public Map<String, Object> search(
      @RequestParam(name = "driver_id", required = false) String driverId,
      @RequestParam(name = "charger_id", required = false) String chargerId,
      @RequestParam(name = "status", required = false) String status,
      @RequestParam(name = "limit", defaultValue = "20") int limit) {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    out.put(
        "items",
        bookings.search(driverId, chargerId, status, limit).stream().map(db::toMap).toList());
    return out;
  }

  @GetMapping("/api/bookings/{id}")
  public Map<String, Object> get(@PathVariable UUID id) {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    out.putAll(db.toMap(bookings.get(id)));
    return out;
  }

  /** Reservation + its saga_log steps + its outbox rows. */
  @GetMapping("/api/bookings/{id}/saga")
  public Map<String, Object> sagaView(@PathVariable UUID id) {
    Map<String, Object> out = get(id);
    BookingSaga.View view = saga.view(id);
    out.put("saga_log", view.sagaLog());
    out.put("outbox", view.outbox());
    return out;
  }

  @PostMapping("/api/bookings/{id}/cancel")
  public Map<String, Object> cancel(@PathVariable UUID id) {
    BookingService.Change change = bookings.cancel(id);
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    out.put("event_id", change.eventId());
    out.putAll(db.toMap(change.booking()));
    return out;
  }
}
