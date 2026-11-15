package ua.evcharge.lib.db;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.Messaging.Envelope;
import ua.evcharge.lib.Messaging.EventBus;

/**
 * Schema migration, transactional outbox with its relay, and the inbox of idempotent consumers.
 * Data access goes through Spring Data JDBC repositories; only the DDL migration uses {@link
 * JdbcTemplate}, since Spring Data does not run schema scripts. Active only in services that have
 * Spring Data JDBC on the classpath.
 */
@Component
@EnableScheduling
@ConditionalOnClass(name = "org.springframework.data.jdbc.repository.config.EnableJdbcRepositories")
public class Database {

  private static final Logger log = LoggerFactory.getLogger("db");

  private static final TypeReference<LinkedHashMap<String, Object>> MAP = new TypeReference<>() {};

  private static final String COMMON_SCHEMA =
      """
      CREATE TABLE IF NOT EXISTS outbox (
        id           uuid PRIMARY KEY,
        event_type   text        NOT NULL,
        payload      jsonb       NOT NULL,
        occurred_at  timestamptz NOT NULL,
        published_at timestamptz
      );
      CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (occurred_at)
        WHERE published_at IS NULL;
      CREATE TABLE IF NOT EXISTS processed_messages (
        message_id   uuid PRIMARY KEY,
        message_type text,
        processed_at timestamptz NOT NULL DEFAULT now()
      );
      """;

  private final JdbcTemplate ddl;
  private final OutboxRepository outbox;
  private final InboxRepository inbox;
  private final TransactionTemplate tx;
  private final EventBus bus;
  private final ObjectMapper json;

  /** Last relay error, so a broker outage is logged once and not every 300 ms. */
  private volatile String relayError;

  public Database(
      JdbcTemplate ddl,
      OutboxRepository outbox,
      InboxRepository inbox,
      TransactionTemplate tx,
      EventBus bus,
      ObjectMapper json) {
    this.ddl = ddl;
    this.outbox = outbox;
    this.inbox = inbox;
    this.tx = tx;
    this.bus = bus;
    this.json = json;
  }

  /** Current time at PostgreSQL {@code timestamptz} precision (microseconds). */
  public static Instant now() {
    return Instant.now().truncatedTo(ChronoUnit.MICROS);
  }

  /** Entity or record as a {@code snake_case} map, e.g. to add fields to a response or event. */
  public Map<String, Object> toMap(Object value) {
    return json.convertValue(value, MAP);
  }

  @PostConstruct
  void migrate() throws IOException {
    String schema =
        new ClassPathResource("db/schema.sql").getContentAsString(StandardCharsets.UTF_8);
    tx.executeWithoutResult(
        s -> {
          // Replicas start together; the advisory lock serialises their DDL.
          ddl.execute("SELECT pg_advisory_xact_lock(424242)");
          ddl.execute(COMMON_SCHEMA + schema);
        });
    log.info("schema ready");
  }

  /**
   * Writes the event to the outbox in the caller's transaction; returns the event id. {@code data}
   * is a map or an entity, serialized to JSON in {@code snake_case}.
   */
  public String addEvent(String type, Object data) {
    UUID id = UUID.randomUUID();
    try {
      outbox.append(id, type, json.writeValueAsString(data));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
    return id.toString();
  }

  /**
   * Inbox check: true only for the first delivery. Runs in the handler's transaction, so a failed
   * handler rolls the record back and the retry processes the message again.
   */
  public boolean firstTime(Envelope message) {
    return inbox.markProcessed(UUID.fromString(message.messageId()), message.type());
  }

  public List<OutboxEvent.Entry> outboxRows(String key, String value) {
    return outbox.findByPayloadField(key, value);
  }

  /**
   * Outbox relay (at-least-once): rows stay unpublished while the broker is down; SKIP LOCKED lets
   * every replica run it.
   */
  @Scheduled(fixedDelay = 300, initialDelay = 1000)
  public void relayOutbox() {
    try {
      Integer sent =
          tx.execute(
              s -> {
                List<OutboxEvent> batch = outbox.lockUnpublished(50);
                if (batch.isEmpty()) {
                  return 0;
                }
                bus.publishAll(batch.stream().map(this::envelope).toList());
                outbox.markPublished(batch.stream().map(OutboxEvent::id).toList());
                return batch.size();
              });
      if (relayError != null) {
        log.info("outbox relay recovered: published {} delayed event(s)", sent);
        relayError = null;
      }
    } catch (RuntimeException e) {
      String error = Messaging.rootMessage(e);
      if (!error.equals(relayError)) {
        log.error("outbox relay failed, events stay in the outbox: {}", error);
      }
      relayError = error;
    }
  }

  private Envelope envelope(OutboxEvent e) {
    try {
      return new Envelope(
          e.id().toString(),
          e.eventType(),
          e.occurredAt().atOffset(ZoneOffset.UTC).toString(),
          null,
          json.readValue(e.payload(), MAP));
    } catch (JsonProcessingException ex) {
      throw new IllegalStateException(ex);
    }
  }
}
