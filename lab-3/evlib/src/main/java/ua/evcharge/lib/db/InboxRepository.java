package ua.evcharge.lib.db;

import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.Repository;

/** Inbox of idempotent consumers. */
public interface InboxRepository extends Repository<ProcessedMessage, UUID> {

  /** True only if the id was not recorded yet (first delivery). */
  @Modifying
  @Query(
      """
      INSERT INTO processed_messages (message_id, message_type) VALUES (:messageId, :messageType)
      ON CONFLICT DO NOTHING""")
  boolean markProcessed(UUID messageId, String messageType);
}
