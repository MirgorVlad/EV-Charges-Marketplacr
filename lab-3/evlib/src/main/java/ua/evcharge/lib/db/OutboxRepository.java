package ua.evcharge.lib.db;

import java.util.Collection;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.Repository;

/** Transactional outbox; jsonb and row locking need PostgreSQL SQL, hence {@code @Query}. */
public interface OutboxRepository extends Repository<OutboxEvent, UUID> {

  /** Appends an event in the caller's transaction; {@code occurred_at} is the transaction time. */
  @Modifying
  @Query(
      """
      INSERT INTO outbox (id, event_type, payload, occurred_at)
      VALUES (:id, :eventType, CAST(:payload AS jsonb), now())""")
  void append(UUID id, String eventType, String payload);

  /** Oldest unpublished events; SKIP LOCKED lets every replica run the relay. */
  @Query(
      """
      SELECT id, event_type, payload::text AS payload, occurred_at, published_at FROM outbox
      WHERE published_at IS NULL ORDER BY occurred_at LIMIT :limit FOR UPDATE SKIP LOCKED""")
  List<OutboxEvent> lockUnpublished(int limit);

  @Modifying
  @Query("UPDATE outbox SET published_at = now() WHERE id IN (:ids)")
  int markPublished(Collection<UUID> ids);

  /** Events whose payload has {@code key = value}, e.g. every event of one booking. */
  @Query(
      """
      SELECT id, event_type, occurred_at, published_at FROM outbox
      WHERE payload ->> :key = :value ORDER BY occurred_at, event_type""")
  List<OutboxEvent.Entry> findByPayloadField(String key, String value);
}
