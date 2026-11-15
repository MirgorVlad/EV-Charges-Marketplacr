package ua.evcharge.billing;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

/** Payment hold for a booking (table {@code payments}); at most one per booking. */
@Table("payments")
public record Payment(
    @Id UUID id,
    UUID bookingId,
    String driverId,
    BigDecimal amount,
    String currency,
    String status,
    String reason,
    Instant createdAt,
    Instant updatedAt) {}
