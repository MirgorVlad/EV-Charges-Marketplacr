package ua.evcharge.lib.db;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

/** Inbox record: a message id that a consumer of this service has already handled. */
@Table("processed_messages")
public record ProcessedMessage(@Id UUID messageId, String messageType, Instant processedAt) {}
