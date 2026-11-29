package ua.evcharge.lib.db;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

/** Row of the transactional outbox; {@code payload} is the jsonb column read as text. */
@Table("outbox")
public record OutboxEvent(
    @Id UUID id, String eventType, String payload, Instant occurredAt, Instant publishedAt) {

  /** Outbox row without the payload, as shown by the saga view. */
  public record Entry(UUID id, String eventType, Instant occurredAt, Instant publishedAt) {}
}
