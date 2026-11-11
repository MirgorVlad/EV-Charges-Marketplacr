package ua.evcharge.lib.db;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.Messaging.Envelope;
import ua.evcharge.lib.Messaging.EventBus;

/**
 * Schema migration, transactional outbox with its relay, and the inbox of idempotent consumers.
 * Active only in services that have JDBC on the classpath.
 */
@Component
@EnableScheduling
@ConditionalOnClass(name = "org.springframework.jdbc.core.simple.JdbcClient")
public class Database {

  private static final Logger log = LoggerFactory.getLogger("db");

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

  private final JdbcClient jdbc;
  private final TransactionTemplate tx;
  private final EventBus bus;
  private final ObjectMapper json;

  /** Last relay error, so a broker outage is logged once and not every 300 ms. */
  private volatile String relayError;

  public Database(JdbcClient jdbc, TransactionTemplate tx, EventBus bus, ObjectMapper json) {
    this.jdbc = jdbc;
    this.tx = tx;
    this.bus = bus;
    this.json = json;
  }

  public JdbcClient jdbc() {
    return jdbc;
  }

  public TransactionTemplate tx() {
    return tx;
  }

  @PostConstruct
  void migrate() throws IOException {
    String schema =
        new ClassPathResource("db/schema.sql").getContentAsString(StandardCharsets.UTF_8);
    tx.executeWithoutResult(
        s -> {
          // Replicas start together; the advisory lock serialises their DDL.
          jdbc.sql("SELECT pg_advisory_xact_lock(424242)").query().singleRow();
          jdbc.sql(COMMON_SCHEMA + schema).update();
        });
    log.info("schema ready");
  }

  /** Writes the event to the outbox in the caller's transaction; returns the event id. */
  public String addEvent(String type, Map<String, Object> data) {
    String id = UUID.randomUUID().toString();
    try {
      jdbc.sql(
              "INSERT INTO outbox (id, event_type, payload, occurred_at) VALUES (?::uuid, ?,"
                  + " ?::jsonb, now())")
          .params(id, type, json.writeValueAsString(data))
          .update();
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
    return id;
  }

  /**
   * Inbox check: true only for the first delivery. Runs in the handler's transaction, so a failed
   * handler rolls the record back and the retry processes the message again.
   */
  public boolean firstTime(Envelope message) {
    return jdbc.sql(
                "INSERT INTO processed_messages (message_id, message_type) VALUES (?::uuid, ?) ON"
                    + " CONFLICT DO NOTHING")
            .params(message.messageId(), message.type())
            .update()
        == 1;
  }

  public List<Map<String, Object>> outboxRows(String key, String value) {
    return jdbc
        .sql(
            "SELECT id, event_type, occurred_at, published_at FROM outbox WHERE payload ->> ? = ?"
                + " ORDER BY occurred_at, event_type")
        .params(key, value)
        .query()
        .listOfRows()
        .stream()
        .map(Database::row)
        .toList();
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
                List<Envelope> batch = new ArrayList<>();
                List<String> ids = new ArrayList<>();
                jdbc.sql(
                        "SELECT id, event_type, payload::text AS payload, occurred_at FROM outbox"
                            + " WHERE published_at IS NULL ORDER BY occurred_at LIMIT 50 FOR"
                            + " UPDATE SKIP LOCKED")
                    .query(
                        (rs, n) -> {
                          UUID id = rs.getObject("id", UUID.class);
                          ids.add(id.toString());
                          batch.add(
                              new Envelope(
                                  id.toString(),
                                  rs.getString("event_type"),
                                  rs.getTimestamp("occurred_at")
                                      .toInstant()
                                      .atOffset(ZoneOffset.UTC)
                                      .toString(),
                                  null,
                                  readMap(rs.getString("payload"))));
                          return id;
                        })
                    .list();
                if (batch.isEmpty()) {
                  return 0;
                }
                bus.publishAll(batch);
                jdbc.sql("UPDATE outbox SET published_at = now() WHERE id = ANY(?::uuid[])")
                    .param(ids.toArray(new String[0]))
                    .update();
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

  @SuppressWarnings("unchecked")
  private Map<String, Object> readMap(String text) {
    try {
      return json.readValue(text, LinkedHashMap.class);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  public static Map<String, Object> row(Map<String, Object> row) {
    Map<String, Object> out = new LinkedHashMap<>();
    row.forEach(
        (k, v) -> {
          if (v instanceof Timestamp t) {
            out.put(k, t.toInstant().atOffset(ZoneOffset.UTC).toString());
          } else if (v instanceof UUID u) {
            out.put(k, u.toString());
          } else {
            out.put(k, v);
          }
        });
    return out;
  }
}
