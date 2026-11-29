package ua.evcharge.booking;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.ReadOnlyProperty;
import org.springframework.data.relational.core.mapping.Table;

/**
 * Step of a booking saga (table {@code saga_log}). {@code id} is a bigserial and {@code at} is set
 * by the database ({@code clock_timestamp()}), so both are null on a new step.
 */
@Table("saga_log")
public record SagaStep(
    @Id Long id, UUID bookingId, @ReadOnlyProperty Instant at, String step, String detail) {

  public static SagaStep of(UUID bookingId, String step, String detail) {
    return new SagaStep(null, bookingId, null, step, detail);
  }

  /** Step as shown by the saga view. */
  public record Entry(Instant at, String step, String detail) {}
}
