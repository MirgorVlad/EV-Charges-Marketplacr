package ua.evcharge.systemtest;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import ua.evcharge.systemtest.Apis.Gateway;
import ua.evcharge.systemtest.Http.Resp;

/** Helpers shared by the scenarios: waiting for the saga, printing calls, logs, SQL, time. */
final class Scenarios {

  static final DateTimeFormatter HMS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

  private Scenarios() {}

  /** Prints a gateway call like "$ POST /api/bookings body=..." and its status and replica. */
  static Resp printCall(Resp r) {
    String path = r.url().replace(Apis.GATEWAY, "");
    String body = r.sentBody() != null ? "  body=" + Http.write(r.sentBody()) : "";
    Report.line("$ " + r.method() + " " + path + body);
    Report.line("  -> HTTP " + r.status() + ", X-Instance: " + r.instance());
    return r;
  }

  /** POST /api/bookings and print the new reservation (or the error). */
  static Resp bookAndPrint(String chargerId, String driverId, Slot slot) {
    Resp r = printCall(Gateway.createBooking(chargerId, driverId, slot));
    if (r.status() == 201) {
      Report.line(
          "  booking " + r.text("booking.id") + " status=" + r.text("booking.status")
              + " amount=" + r.text("booking.quote_total")
              + " event_id(booking.created)=" + r.text("event_id") + "  at " + clock());
    } else {
      Report.line("  " + r.body());
    }
    return r;
  }

  /** Polls GET /api/bookings/{id} until it has the expected status; returns the last status. */
  static String waitForStatus(String bookingId, String expected, double timeoutSec) {
    double deadline = now() + timeoutSec;
    String status = "?";
    while (now() < deadline) {
      status = Gateway.getBooking(bookingId).text("status");
      if (expected.equals(status)) {
        break;
      }
      sleep(0.2);
    }
    return status;
  }

  /** Polls until the saga leaves Pending; prints when and how; returns the booking. */
  static Resp waitUntilSettled(String bookingId, double t0, double timeoutSec) {
    double deadline = now() + timeoutSec;
    while (now() < deadline && "Pending".equals(Gateway.getBooking(bookingId).text("status"))) {
      sleep(0.25);
    }
    Resp booking = Gateway.getBooking(bookingId);
    String reason = booking.text("cancel_reason");
    Report.printf(
        "  booking %s: Pending -> %s after %.2f s (%s)%s",
        bookingId,
        booking.text("status"),
        now() - t0,
        clock(),
        reason != null ? "\n    cancel_reason: " + reason : "");
    return booking;
  }

  /** GET /api/bookings/{id}/saga: prints the saga_log steps and when each outbox row was sent. */
  static Resp showSaga(String bookingId) {
    Resp view = Gateway.getBookingSaga(bookingId);
    Report.line("$ GET /api/bookings/" + bookingId + "/saga");
    String reason = view.text("cancel_reason");
    Report.line(
        "  status=" + view.text("status") + (reason != null ? "  cancel_reason=" + reason : ""));
    Report.line("  saga_log:");
    OffsetDateTime first = null;
    for (JsonNode step : view.list("saga_log")) {
      OffsetDateTime at = OffsetDateTime.parse(step.path("at").asText());
      first = first == null ? at : first;
      Report.printf(
          "    %s  +%6.2f s  %-34s %s",
          at.format(HMS),
          Duration.between(first, at).toMillis() / 1000.0,
          step.path("step").asText(),
          step.path("detail").asText());
    }
    Report.line("  outbox (booking-service):");
    for (JsonNode event : view.list("outbox")) {
      JsonNode published = event.path("published_at");
      String delay =
          published.isNull() || published.isMissingNode()
              ? "NOT PUBLISHED"
              : String.format(
                  "published after %.2f s",
                  Duration.between(
                              OffsetDateTime.parse(event.path("occurred_at").asText()),
                              OffsetDateTime.parse(published.asText()))
                          .toMillis()
                      / 1000.0);
      Report.printf(
          "    %-18s id=%s occurred %s  published %s  (%s)",
          event.path("event_type").asText(),
          event.path("id").asText(),
          hms(event.path("occurred_at")),
          hms(published),
          delay);
    }
    return view;
  }

  /** Step names of a booking's saga_log, in order. */
  static List<String> sagaSteps(String bookingId) {
    return Gateway.getBookingSaga(bookingId).list("saga_log").stream()
        .map(s -> s.path("step").asText())
        .toList();
  }

  /** GET /api/payments?booking_id=...: prints the billing side of one saga. */
  static List<JsonNode> showPayments(String bookingId) {
    Report.line("$ GET /api/payments?booking_id=" + bookingId);
    List<JsonNode> payments = Gateway.payments(bookingId).list("items");
    if (payments.isEmpty()) {
      Report.line("  (no payment rows)");
    }
    for (JsonNode p : payments) {
      Report.line(
          "  payment " + p.path("status").asText() + " " + p.path("amount").asText() + " "
              + p.path("currency").asText()
              + (p.hasNonNull("reason") ? "  reason=" + p.path("reason").asText() : ""));
    }
    return payments;
  }

  /** Runs SQL with psql in the given service database and prints command and result. */
  static void showSql(String db, String sql) {
    Report.line("$ psql -d " + db + " -c \"" + sql + "\"");
    for (String line : Stack.psql(db, sql).split("\n")) {
      Report.line("  " + line);
    }
  }

  /** Prints up to {@code max} log lines of a service (since a moment) mentioning any of ids. */
  static void showLogs(String service, String since, List<String> ids, int max) {
    Report.line("$ docker compose logs " + service + " | grep <ids>");
    int shown = 0;
    for (String line : Stack.logs(service, since)) {
      if (ids.stream().anyMatch(line::contains)) {
        String text = line.length() > 11 ? line.substring(11) : line; // drop the date
        Report.line("  " + text.replaceAll("\\s+", " "));
        if (++shown >= max) {
          break;
        }
      }
    }
    if (shown == 0) {
      Report.line("  (no lines)");
    }
  }

  /** "HH:mm:ss.SSS" part of a log line that starts with "yyyy-MM-dd HH:mm:ss.SSS". */
  static String timeOf(String logLine) {
    return logLine.length() >= 23 ? logLine.substring(11, 23) : logLine;
  }

  static String clock() {
    return OffsetDateTime.now(ZoneOffset.UTC).format(HMS) + " UTC";
  }

  static String hms(JsonNode isoTime) {
    return isoTime.isNull() || isoTime.isMissingNode()
        ? "-"
        : OffsetDateTime.parse(isoTime.asText()).format(HMS);
  }

  /** Monotonic seconds, for measuring durations. */
  static double now() {
    return System.nanoTime() / 1e9;
  }

  static void sleep(double seconds) {
    try {
      Thread.sleep((long) (seconds * 1000));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  static String bar(int n) {
    return "#".repeat(n);
  }
}
