package ua.evcharge.systemtest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static ua.evcharge.systemtest.Scenarios.bookAndPrint;
import static ua.evcharge.systemtest.Scenarios.clock;
import static ua.evcharge.systemtest.Scenarios.now;
import static ua.evcharge.systemtest.Scenarios.sagaSteps;
import static ua.evcharge.systemtest.Scenarios.showLogs;
import static ua.evcharge.systemtest.Scenarios.showPayments;
import static ua.evcharge.systemtest.Scenarios.showSaga;
import static ua.evcharge.systemtest.Scenarios.showSql;
import static ua.evcharge.systemtest.Scenarios.sleep;
import static ua.evcharge.systemtest.Scenarios.waitForStatus;
import static ua.evcharge.systemtest.Scenarios.waitUntilSettled;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import ua.evcharge.systemtest.Apis.Gateway;
import ua.evcharge.systemtest.Apis.RabbitMq;
import ua.evcharge.systemtest.Http.Resp;

/**
 * Lab 3 scenarios: transactional outbox and inbox, retries and DLQ, saga compensation by DLQ and
 * by timeout, consistency between the booking and billing databases.
 */
class Lab3ScenariosTest extends SystemTest {

  /**
   * Transactional outbox: with RabbitMQ stopped, POST /api/bookings still commits (reservation +
   * outbox row in one transaction); the relay publishes the row once the broker is back. Then a
   * duplicate delivery is forced and the consumer's inbox (processed_messages) drops it.
   */
  @Test
  @Order(1)
  @DisplayName("outbox: broker down -> event waits in the outbox; duplicate dropped by the inbox")
  void outbox() {
    String since = Stack.logsSince();
    Report.title("1. Outbox and inbox tables (booking DB)");
    showSql("booking", "\\d outbox");
    showSql("booking", "\\d processed_messages");

    String bookingId;
    String eventId;
    double t0;
    try {
      Report.title("2. Broker outage: docker compose stop rabbitmq");
      Report.line("  " + clock() + "  " + Stack.indent(Stack.compose("stop", "rabbitmq")));

      Report.title("3. Booking while RabbitMQ is down: the local transaction still commits");
      t0 = now();
      Resp booked =
          bookAndPrint("ch-001", "drv-taras", Slot.of(Slot.randomDay(20, 300), 9, 2));
      assertThat(booked.status()).isEqualTo(201);
      bookingId = booked.text("booking.id");
      eventId = booked.text("event_id");
      sleep(2);
      showSql(
          "booking",
          "SELECT event_type, to_char(occurred_at, 'HH24:MI:SS.MS') AS occurred,"
              + " to_char(published_at, 'HH24:MI:SS.MS') AS published FROM outbox"
              + " WHERE payload->>'booking_id' = '" + bookingId + "'");
      String status = Gateway.getBooking(bookingId).text("status");
      Report.line("  booking status now: " + status);
      assertThat(status).isEqualTo("Pending");
      assertThat(Stack.psqlValue(
              "booking", "SELECT published_at IS NULL FROM outbox WHERE id = '" + eventId + "'"))
          .as("booking.created waits in the outbox")
          .isEqualTo("t");
    } finally {
      Report.title("4. docker compose start rabbitmq: the relay publishes the stored event");
      Report.line("  " + clock() + "  " + Stack.indent(Stack.compose("start", "rabbitmq")));
    }
    await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500))
        .until(RabbitMq::isUp);
    Report.printf("  RabbitMQ API answers again after %.1f s since the booking", now() - t0);
    Resp settled = waitUntilSettled(bookingId, t0, 40);
    showLogs("booking-service", since, List.of("outbox relay"), 4);
    Resp saga = showSaga(bookingId);

    assertThat(settled.text("status")).isEqualTo("Confirmed");
    assertThat(Stack.logLines("booking-service", since, "outbox relay failed")).isNotEmpty();
    assertThat(Stack.logLines("booking-service", since, "outbox relay recovered")).isNotEmpty();
    assertThat(saga.list("outbox"))
        .filteredOn(e -> eventId.equals(e.path("id").asText()))
        .singleElement()
        .satisfies(e -> assertThat(e.path("published_at").isNull()).isFalse());

    Report.title("5. At-least-once delivery: the same message arrives twice, the inbox drops it");
    Report.line("  Simulate a relay crash after publishing but before marking the row:");
    showSql("booking", "UPDATE outbox SET published_at = NULL WHERE id = '" + eventId + "'");
    await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> !Stack.logLines(
                "billing-service", since, "duplicate booking.created id=" + eventId)
            .isEmpty());
    showSql(
        "booking",
        "SELECT event_type, to_char(published_at, 'HH24:MI:SS.MS') AS published FROM outbox"
            + " WHERE id = '" + eventId + "'");
    showLogs("billing-service", since, List.of(eventId, bookingId), 6);
    showSql(
        "billing",
        "SELECT message_id, message_type, to_char(processed_at, 'HH24:MI:SS.MS') AS processed"
            + " FROM processed_messages WHERE message_id = '" + eventId + "'");
    List<JsonNode> payments = showPayments(bookingId);
    String status = Gateway.getBooking(bookingId).text("status");
    Report.line("  booking status: " + status);

    assertThat(Stack.psqlValue(
            "billing",
            "SELECT count(*) FROM processed_messages WHERE message_id = '" + eventId + "'"))
        .isEqualTo("1");
    assertThat(payments).extracting(p -> p.path("status").asText()).containsExactly("Authorized");
    assertThat(status).isEqualTo("Confirmed");
  }

  /**
   * Saga compensation triggered by the DLQ. Drivers whose id starts with "fault-" make a trigger
   * in the billing DB throw on INSERT INTO payments; billing's consumer tries 3 times, then the
   * message is dead-lettered to billing.booking-events.dlq. booking-service listens to that DLQ
   * and runs the compensating transaction Pending -> Cancelled.
   */
  @Test
  @Order(2)
  @DisplayName("dlq: billing write fails -> 3 attempts -> DLQ -> booking compensates")
  void dlq() {
    String dlq = "billing.booking-events.dlq";
    String since = Stack.logsSince();
    long deliveredBefore = RabbitMq.delivered(dlq);

    Report.title("1. Booking for driver 'fault-drv-nazar': billing's INSERT INTO payments throws");
    double t0 = now();
    Resp booked =
        bookAndPrint("ch-003", "fault-drv-nazar", Slot.of(Slot.randomDay(20, 300), 14, 3));
    assertThat(booked.status()).isEqualTo(201);
    String bookingId = booked.text("booking.id");
    String eventId = booked.text("event_id");
    Resp settled = waitUntilSettled(bookingId, t0, 40);
    await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> "Voided".equals(Gateway.paymentStatus(bookingId)));

    Report.title("2. billing-service (consumer): 3 attempts, each rolled back, then DEAD-LETTER");
    showLogs("billing-service", since, List.of(eventId, bookingId), 10);
    Report.title("3. booking-service (producer): DLQ consumer runs the compensating transaction");
    showLogs("booking-service", since, List.of(eventId, bookingId), 10);
    Report.title("4. Saga log and outbox of the reservation");
    showSaga(bookingId);

    Report.title("5. Billing after the saga: no hold, no payment event, compensation recorded");
    List<JsonNode> payments = showPayments(bookingId);
    showSql(
        "billing",
        "SELECT event_type, to_char(occurred_at, 'HH24:MI:SS.MS') AS occurred FROM outbox"
            + " WHERE payload->>'booking_id' = '" + bookingId + "'");
    showSql(
        "billing",
        "SELECT message_type, to_char(processed_at, 'HH24:MI:SS.MS') AS processed"
            + " FROM processed_messages WHERE message_id = '" + eventId + "'");
    Report.line(
        "  (no row for booking.created: the failed attempts rolled back their inbox record too)");

    Report.title("6. Dead-letter queue " + dlq + " (management API, stats every 5 s)");
    await()
        .atMost(Duration.ofSeconds(20))
        .pollInterval(Duration.ofMillis(500))
        .until(() -> RabbitMq.delivered(dlq) > deliveredBefore);
    Resp queue = RabbitMq.queue(dlq);
    Report.printf(
        "  messages delivered from the DLQ: %d -> %d, ready now: %s, consumers: %s",
        deliveredBefore,
        RabbitMq.delivered(dlq),
        queue.text("messages_ready"),
        queue.text("consumers"));

    Report.title("7. notification-service saw the whole story");
    showLogs("notification-service", since, List.of(bookingId), 10);

    assertThat(settled.text("status")).isEqualTo("Cancelled");
    assertThat(settled.text("cancel_reason")).contains("dead-lettered");
    assertThat(Stack.logLines("billing-service", since, "CONSUME FAILED", eventId))
        .as("delivery attempts").hasSize(3);
    assertThat(Stack.logLines("billing-service", since, "DEAD-LETTER", eventId)).hasSize(1);
    assertThat(Stack.logLines("booking-service", since, "COMPENSATE by DLQ", bookingId))
        .hasSize(1);
    assertThat(sagaSteps(bookingId)).containsExactly("Pending", "Cancelled");
    assertThat(payments).singleElement().satisfies(p -> {
      assertThat(p.path("status").asText()).isEqualTo("Voided");
      assertThat(p.path("reason").asText()).startsWith("no hold placed");
    });
    assertThat(billingEvents(bookingId)).as("billing published nothing").isEmpty();
    assertThat(Stack.psqlValue(
            "billing",
            "SELECT count(*) FROM processed_messages WHERE message_id = '" + eventId + "'"))
        .as("inbox record rolled back with every failed attempt")
        .isEqualTo("0");
  }

  /**
   * Saga timeout, lock longer than all retries (45 s): billing's three attempts each give up after
   * lock_timeout (12 s); the saga timeout (30 s) compensates first; the message reaching the DLQ
   * later finds the booking already Cancelled; no hold is ever placed.
   */
  @Test
  @Order(3)
  @DisplayName("timeout 45: saga timeout compensates, the late DLQ message is ignored")
  void timeoutLockOutlastsRetries() {
    TimeoutRun run = timeout(45);
    assertThat(run.booking().text("status")).isEqualTo("Cancelled");
    assertThat(run.booking().text("cancel_reason")).contains("saga timeout");
    assertThat(sagaSteps(run.bookingId()))
        .containsExactly("Pending", "Cancelled", "compensation by DLQ skipped");
    assertThat(Stack.logLines(
            "billing-service", run.since(), "CONSUME FAILED", "lock timeout", run.eventId()))
        .as("every attempt hit lock_timeout").hasSize(3);
    assertThat(run.payments()).singleElement().satisfies(p -> {
      assertThat(p.path("status").asText()).isEqualTo("Voided");
      assertThat(p.path("reason").asText()).startsWith("no hold placed; saga timeout");
    });
    assertThat(billingEvents(run.bookingId())).isEmpty();
  }

  /**
   * Saga timeout, lock shorter than the retries (35 s): the saga timeout compensates, then the
   * third attempt places the hold; the late payment.authorized is ignored by booking-service and
   * booking.cancelled makes billing void the hold.
   */
  @Test
  @Order(4)
  @DisplayName("timeout 35: late payment verdict is ignored, the hold is voided")
  void timeoutLateVerdict() {
    TimeoutRun run = timeout(35);
    assertThat(run.booking().text("status")).isEqualTo("Cancelled");
    assertThat(run.booking().text("cancel_reason")).contains("saga timeout");
    await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(() -> assertThat(sagaSteps(run.bookingId()))
            .containsExactly(
                "Pending", "Cancelled", "ignored payment.authorized", "received payment.voided"));
    assertThat(run.payments()).singleElement().satisfies(p -> {
      assertThat(p.path("status").asText()).isEqualTo("Voided");
      assertThat(p.path("reason").asText()).startsWith("saga timeout");
    });
    assertThat(billingEvents(run.bookingId()))
        .containsExactly("payment.authorized", "payment.voided");
  }

  /** Result of one timeout scenario run. */
  record TimeoutRun(
      String bookingId, String eventId, String since, Resp booking, List<JsonNode> payments) {}

  /**
   * Saga compensation triggered by the timeout. A separate session holds an EXCLUSIVE lock on
   * billing.payments; billing's writes give up after lock_timeout (12 s) and are retried. After
   * 30 s in Pending, booking-service's timeout scanner compensates.
   */
  private TimeoutRun timeout(int lockSeconds) {
    String since = Stack.logsSince();
    Report.title(
        "1. Hold an EXCLUSIVE lock on billing.payments for " + lockSeconds
            + " s (a long maintenance job)");
    String lockSql =
        "BEGIN; LOCK TABLE payments IN EXCLUSIVE MODE; SELECT pg_sleep(" + lockSeconds
            + "); COMMIT;";
    Report.line("$ psql -d billing -c \"" + lockSql + "\" &   (started " + clock() + ")");
    Process lock = Stack.psqlInBackground("billing", lockSql);
    try {
      sleep(1.5);
      Report.title("2. Booking for a normal driver: billing's write waits for the lock (12 s)");
      double t0 = now();
      Resp booked =
          bookAndPrint("ch-001", "drv-oksana", Slot.of(Slot.randomDay(20, 300), 20, 2));
      assertThat(booked.status()).isEqualTo(201);
      String bookingId = booked.text("booking.id");
      String eventId = booked.text("event_id");
      Resp settled = waitUntilSettled(bookingId, t0, 60);

      Report.title("3. Waiting until the lock is released and billing has settled (Voided)");
      await()
          .atMost(Duration.ofSeconds(45))
          .pollInterval(Duration.ofMillis(500))
          .until(() -> "Voided".equals(Gateway.paymentStatus(bookingId)));
      lock.waitFor(30, TimeUnit.SECONDS);
      Report.printf("  done %.1f s after the booking (%s)", now() - t0, clock());
      sleep(1);

      Report.title("4. billing-service (consumer): lock timeouts and retries, then the cancel");
      showLogs("billing-service", since, List.of(eventId, bookingId), 12);
      Report.title("5. booking-service (producer): saga timeout compensates; late messages change"
          + " nothing");
      showLogs("booking-service", since, List.of(eventId, bookingId), 10);
      Report.title("6. Saga log and outbox of the reservation");
      showSaga(bookingId);
      Report.title("7. Billing after the saga");
      List<JsonNode> payments = showPayments(bookingId);
      showSql(
          "billing",
          "SELECT event_type FROM outbox WHERE payload->>'booking_id' = '" + bookingId + "'");
      return new TimeoutRun(bookingId, eventId, since, settled, payments);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    } finally {
      if (lock.isAlive()) {
        lock.destroy();
      }
    }
  }

  /**
   * Many sagas at once on scaled services, then the cross-service invariant is checked through the
   * APIs of both services: Confirmed <-> Authorized, Rejected <-> Declined, Cancelled <-> Voided.
   */
  @Test
  @Order(5)
  @DisplayName("consistency: 30 sagas in parallel on 2+2 replicas, booking DB vs billing DB")
  void consistency() throws InterruptedException {
    int n = 30;
    Report.title("Scale booking-service and billing-service to 2 replicas");
    Stack.scale(Map.of("booking-service", 2, "billing-service", 2));

    Report.title(n + " bookings in parallel: normal / over the 1500 UAH limit / fault- driver");
    int baseDay = Slot.randomDay(400, 3000);
    String[] kinds = {"normal", "normal", "normal", "over-limit", "fault"};
    String[] kindOfCall = new String[n];
    List<Future<Resp>> calls = new ArrayList<>();
    ExecutorService pool = Executors.newFixedThreadPool(6); // at most 6 requests at a time
    double t0 = now();
    for (int i = 0; i < n; i++) {
      String kind = kinds[i % kinds.length];
      String chargerId = kind.equals("over-limit") ? "ch-002" : "ch-001"; // ch-002 8 h > 1500
      String driverId = kind.equals("fault") ? "fault-drv-" + i : "drv-" + i; // fault -> DLQ
      Slot slot = Slot.of(baseDay + i, 8, kind.equals("over-limit") ? 8 : 2);
      kindOfCall[i] = kind;
      calls.add(pool.submit(() -> Gateway.createBooking(chargerId, driverId, slot)));
    }
    Map<String, String> kindByBooking = new LinkedHashMap<>();
    Map<String, Integer> acceptedBy = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      Resp r;
      try {
        r = calls.get(i).get();
      } catch (ExecutionException e) {
        throw new IllegalStateException(e);
      }
      if (r.status() == 201) {
        kindByBooking.put(r.text("booking.id"), kindOfCall[i]);
        acceptedBy.merge(r.instance(), 1, Integer::sum);
      } else {
        Report.line("  POST failed: HTTP " + r.status() + " " + r.body());
      }
    }
    pool.shutdown();
    Report.printf(
        "  created %d bookings in %.2f s; accepted by %s",
        kindByBooking.size(), now() - t0, acceptedBy);

    Report.title("Driver cancels two confirmed bookings");
    double deadline = now() + 20;
    List<String> cancelled = new ArrayList<>();
    for (Map.Entry<String, String> booking : kindByBooking.entrySet()) {
      if (cancelled.size() == 2 || now() > deadline) {
        break;
      }
      if (booking.getValue().equals("normal")) {
        waitForStatus(booking.getKey(), "Confirmed", 10);
        Resp r = Gateway.cancelBooking(booking.getKey());
        Report.line("  cancel " + booking.getKey() + " -> HTTP " + r.status());
        cancelled.add(booking.getKey());
      }
    }

    Report.title("Final state of every saga (booking DB vs billing DB)");
    Map<String, String> expectedPayment =
        Map.of("Confirmed", "Authorized", "Rejected", "Declined", "Cancelled", "Voided");
    Map<String, Integer> summary = new TreeMap<>();
    List<String> violations = new ArrayList<>();
    deadline = now() + 45;
    while (true) { // sagas settle asynchronously: re-check until consistent or 45 s passed
      summary.clear();
      violations.clear();
      for (Map.Entry<String, String> booking : kindByBooking.entrySet()) {
        String id = booking.getKey();
        String bookingStatus = Gateway.getBooking(id).text("status");
        String payment = Gateway.paymentStatus(id);
        String kind = cancelled.contains(id) ? "normal+cancel" : booking.getValue();
        summary.merge(
            String.format("%-14s booking=%-10s payment=%s", kind, bookingStatus, payment),
            1,
            Integer::sum);
        if (!payment.equals(expectedPayment.get(bookingStatus))) {
          violations.add(id + " booking=" + bookingStatus + " payment=" + payment);
        }
      }
      if (violations.isEmpty() || now() > deadline) {
        break;
      }
      sleep(1);
    }
    summary.forEach((k, v) -> Report.printf("  %-56s %3d", k, v));
    Report.printf(
        "  invariant Confirmed<->Authorized, Rejected<->Declined, Cancelled<->Voided: %d of %d"
            + " sagas consistent, %d violation(s) (%.1f s after start)",
        kindByBooking.size() - violations.size(),
        kindByBooking.size(),
        violations.size(),
        now() - t0);
    violations.forEach(v -> Report.line("  VIOLATION " + v));

    assertThat(kindByBooking).as("bookings created").hasSize(n);
    assertThat(acceptedBy).as("booking replicas that accepted requests").hasSize(2);
    assertThat(cancelled).hasSize(2);
    assertThat(violations).as("cross-service invariant").isEmpty();
  }

  /** Summary of the outbox / inbox / saga tables in both databases; every event got published. */
  @Test
  @Order(6)
  @DisplayName("tables: outbox / inbox / saga_log / payments summary")
  void tables() {
    Report.title("booking DB");
    showSql(
        "booking",
        "SELECT status, cancel_reason IS NOT NULL AS has_reason, count(*) FROM bookings"
            + " GROUP BY 1, 2 ORDER BY 1");
    showSql(
        "booking",
        "SELECT left(coalesce(cancel_reason, '-'), 60) AS cancel_reason, count(*) FROM bookings"
            + " WHERE status = 'Cancelled' GROUP BY 1 ORDER BY 2 DESC");
    showSql(
        "booking",
        "SELECT event_type, count(*) AS rows, count(published_at) AS published FROM outbox"
            + " GROUP BY 1 ORDER BY 1");
    showSql(
        "booking", "SELECT message_type, count(*) FROM processed_messages GROUP BY 1 ORDER BY 1");
    showSql("booking", "SELECT step, count(*) FROM saga_log GROUP BY 1 ORDER BY 2 DESC");
    Report.title("billing DB");
    showSql("billing", "SELECT status, count(*) FROM payments GROUP BY 1 ORDER BY 1");
    showSql(
        "billing",
        "SELECT event_type, count(*) AS rows, count(published_at) AS published FROM outbox"
            + " GROUP BY 1 ORDER BY 1");
    showSql(
        "billing", "SELECT message_type, count(*) FROM processed_messages GROUP BY 1 ORDER BY 1");

    for (String db : List.of("catalog", "booking", "billing")) {
      await()
          .atMost(Duration.ofSeconds(10))
          .untilAsserted(() -> assertThat(Stack.psqlValue(
                  db, "SELECT count(*) FROM outbox WHERE published_at IS NULL"))
              .as("unpublished outbox rows in %s", db)
              .isEqualTo("0"));
    }
    assertThat(Stack.psqlValue(
            "booking", "SELECT count(*) FROM bookings WHERE status = 'Pending'"
                + " AND created_at < now() - interval '1 minute'"))
        .as("no saga is stuck in Pending")
        .isEqualTo("0");
  }

  /** Event types billing-service wrote to its outbox for a booking, oldest first. */
  private static List<String> billingEvents(String bookingId) {
    String rows =
        Stack.psqlValue(
            "billing",
            "SELECT event_type FROM outbox WHERE payload->>'booking_id' = '" + bookingId
                + "' ORDER BY occurred_at");
    return rows.isEmpty() ? List.of() : List.of(rows.split("\n"));
  }
}
