package ua.evcharge.systemtest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static ua.evcharge.systemtest.Apis.object;
import static ua.evcharge.systemtest.Scenarios.bar;
import static ua.evcharge.systemtest.Scenarios.now;
import static ua.evcharge.systemtest.Scenarios.printCall;
import static ua.evcharge.systemtest.Scenarios.sleep;
import static ua.evcharge.systemtest.Scenarios.timeOf;
import static ua.evcharge.systemtest.Scenarios.waitForStatus;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import ua.evcharge.systemtest.Apis.Consul;
import ua.evcharge.systemtest.Apis.Gateway;
import ua.evcharge.systemtest.Apis.RabbitMq;
import ua.evcharge.systemtest.Apis.Traefik;
import ua.evcharge.systemtest.Http.Resp;

/**
 * Lab 2 scenarios: discovery and gateway, synchronous chain, asynchronous events and the booking
 * saga, RabbitMQ topology, load balancing, competing consumers, failover, circuit breaker.
 */
class Lab2ScenariosTest extends SystemTest {

  /** Every replica is registered in Consul with a passing check; Traefik routes to all of them. */
  @Test
  @Order(1)
  @DisplayName("status: Consul registry and Traefik routes")
  void status() {
    Report.title("docker compose ps");
    Report.line(
        Stack.compose("ps", "--format", "table {{.Name}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"));

    Report.title("Consul registry: GET /v1/health/service/<name>");
    for (String service : Stack.SERVICES) {
      List<JsonNode> instances = Consul.instances(service, false);
      Report.line(service + ": " + instances.size() + " instance(s)");
      assertThat(instances).as("%s registered in Consul", service).isNotEmpty();
      for (JsonNode entry : instances) {
        JsonNode registration = entry.path("Service");
        List<String> checks = new ArrayList<>();
        for (JsonNode check : entry.path("Checks")) {
          if (!check.path("ServiceID").asText().isEmpty()) { // skip the agent's node check
            checks.add(check.path("Status").asText());
          }
        }
        List<String> routeTags = new ArrayList<>();
        registration.path("Tags").forEach(tag -> {
          if (tag.asText().contains("rule")) {
            routeTags.add("'" + tag.asText() + "'");
          }
        });
        String name = registration.path("Meta").path("instance").asText();
        Report.printf(
            "  - %-24s %s:%s  health=%s  tags=%s",
            name,
            registration.path("Address").asText(),
            registration.path("Port").asText(),
            String.join(",", checks),
            routeTags);
        assertThat(checks).as("health checks of %s", name).containsOnly("passing");
        assertThat(routeTags).as("Traefik route tag of %s", name).isNotEmpty();
      }
    }

    Report.title("Traefik (api-gateway): GET /api/http/services and /api/http/routers");
    for (JsonNode service : Traefik.services()) {
      List<String> servers = new ArrayList<>();
      service.path("loadBalancer").path("servers")
          .forEach(s -> servers.add("'" + s.path("url").asText() + "'"));
      servers.sort(null);
      Report.line(service.path("name").asText() + ": " + servers);
    }
    List<String> rules = new ArrayList<>();
    for (JsonNode router : Traefik.routers()) {
      Report.line(
          "router " + router.path("name").asText() + ": rule=" + router.path("rule").asText()
              + " -> " + router.path("service").asText());
      rules.add(router.path("rule").asText());
    }
    assertThat(String.join(" ", rules))
        .contains("/api/chargers", "/api/bookings", "/api/trace", "/api/quotes", "/api/payments",
            "/api/notifications");
    for (String service : Stack.SERVICES) {
      assertThat(Traefik.servers(service))
          .as("Traefik pool of %s = healthy replicas in Consul", service)
          .isEqualTo(Consul.healthyReplicas(service).size());
    }
  }

  /** Synchronous communication: the message passes gateway -> booking -> billing -> catalog. */
  @Test
  @Order(2)
  @DisplayName("trace: synchronous chain gateway -> booking -> billing -> catalog")
  void trace() {
    Report.title("GET " + Apis.GATEWAY + "/api/trace?msg=hello");
    Resp r = Gateway.trace("hello", 10);
    Report.line("HTTP " + r.status() + "; X-Instance: " + r.instance());
    Report.line("message: " + r.text("message"));
    int i = 1;
    List<String> services = new ArrayList<>();
    for (JsonNode hop : r.list("hops")) {
      Report.printf(
          "hop %d: %s [%s @ %s]",
          i++, hop.path("service").asText(), hop.path("instance").asText(),
          hop.path("address").asText());
      Report.line(
          "        received: " + hop.path("protocol").asText() + " from "
              + hop.path("caller").asText());
      if (hop.has("next")) {
        Report.line("        next:     " + hop.path("next").asText());
      }
      services.add(hop.path("service").asText());
    }
    assertThat(r.status()).isEqualTo(200);
    assertThat(services).containsExactly("booking-service", "billing-service", "catalog-service");
    assertThat(r.text("message")).contains("hello");
  }

  /**
   * Asynchronous communication and the booking saga.
   *
   * <pre>
   *   1-2  catalog: create and modify a charger    -> charger.registered / charger.updated
   *   3    booking: sync calls, Pending -> Confirmed (billing placed a hold: payment.authorized)
   *   4    the same slot again                     -> 409 Conflict
   *   5    booking above the 1500 UAH limit        -> payment.declined -> Rejected
   *   6    cancel the confirmed booking            -> booking.cancelled -> billing voids the hold
   *   7    notification-service consumed every one of these events
   * </pre>
   */
  @Test
  @Order(3)
  @DisplayName("saga: entity events, booking confirmed / refused / rejected / cancelled")
  void saga() {
    String chargerId = "ch-demo-" + (Instant.now().getEpochSecond() % 100000);
    int day = Slot.randomDay(10, 290);

    Report.title("1. Create an entity (Catalog): charger.registered goes to RabbitMQ");
    Resp r =
        printCall(
            Gateway.createCharger(
                object(
                    "id", chargerId,
                    "host_id", "host-mykola",
                    "title", "Приватний будинок, Ірпінь",
                    "address", "Ірпінь, вул. Університетська, 5",
                    "connector_type", "Type2",
                    "power_kw", 22,
                    "tariff_per_kwh", 10.0)));
    Report.line("  charger=" + r.text("id") + " event_id=" + r.text("event_id"));
    assertThat(r.status()).isEqualTo(201);
    assertThat(r.text("event_id")).isNotBlank();

    Report.title("2. Modify the entity: charger.updated goes to RabbitMQ");
    r = printCall(Gateway.updateCharger(chargerId, object("tariff_per_kwh", 11.5)));
    Report.line(
        "  tariff_per_kwh=" + r.text("tariff_per_kwh") + " event_id=" + r.text("event_id"));
    assertThat(r.status()).isEqualTo(200);
    assertThat(r.node("tariff_per_kwh").asDouble()).isEqualTo(11.5);

    Report.title("3. Booking: sync calls (catalog, billing->catalog), then booking.created -> saga");
    Slot evening = Slot.of(day, 18, 2);
    double t0 = now();
    r = printCall(Gateway.createBooking(chargerId, "drv-taras", evening));
    String confirmedId = r.text("booking.id");
    Report.line("  sync calls: " + r.node("sync_calls"));
    Report.line(
        "  quote: " + r.text("quote.estimated_kwh") + " kWh x " + r.text("quote.tariff_per_kwh")
            + " + fee " + r.text("quote.booking_fee") + " = " + r.text("quote.total")
            + " " + r.text("quote.currency"));
    Report.line(
        "  booking " + confirmedId + ": status right after POST = " + r.text("booking.status"));
    assertThat(r.status()).isEqualTo(201);
    assertThat(r.text("booking.status")).isEqualTo("Pending");
    assertThat(r.node("sync_calls").fieldNames())
        .toIterable()
        .containsExactly("catalog-service", "billing-service", "billing->catalog");
    String status = waitForStatus(confirmedId, "Confirmed", 10);
    Report.printf(
        "  after payment.authorized -> status = %s (%.2f s after POST)", status, now() - t0);
    assertThat(status).isEqualTo("Confirmed");

    Report.title("4. Overlapping slot on the same charger is refused");
    r = printCall(Gateway.createBooking(chargerId, "drv-oksana", evening));
    Report.line("  detail: " + r.text("detail"));
    assertThat(r.status()).isEqualTo(409);
    assertThat(r.text("detail")).contains(confirmedId);

    Report.title("5. Expensive booking: billing declines the hold -> compensation (booking Rejected)");
    r = printCall(Gateway.createBooking("ch-002", "drv-oksana", Slot.of(day, 8, 8))); // 8 h, 50 kW
    if (r.status() == 409) { // slot taken by an earlier run: take the next day
      r = printCall(Gateway.createBooking("ch-002", "drv-oksana", Slot.of(day + 1, 8, 8)));
    }
    String rejectedId = r.text("booking.id");
    Report.line("  quote total = " + r.text("quote.total") + " UAH (limit 1500)");
    assertThat(r.status()).isEqualTo(201);
    assertThat(r.node("quote.total").asDouble()).isGreaterThan(1500);
    status = waitForStatus(rejectedId, "Rejected", 10);
    Report.line("  booking " + rejectedId + ": final status = " + status);
    assertThat(status).isEqualTo("Rejected");

    Report.title("6. Cancel the confirmed booking: booking.cancelled -> billing voids the hold");
    assertThat(printCall(Gateway.cancelBooking(confirmedId)).status()).isEqualTo(200);
    await()
        .atMost(Duration.ofSeconds(10))
        .until(() -> "Voided".equals(Gateway.paymentStatus(confirmedId)));
    for (String bookingId : List.of(confirmedId, rejectedId)) {
      for (JsonNode payment : Gateway.payments(bookingId).list("items")) {
        Report.line(
            "  payment for " + bookingId + ": " + payment.path("status").asText() + " "
                + payment.path("amount").asText() + " " + payment.path("currency").asText()
                + (payment.hasNonNull("reason")
                    ? " reason=" + payment.path("reason").asText()
                    : ""));
      }
    }
    assertThat(Gateway.paymentStatus(confirmedId)).isEqualTo("Voided");
    assertThat(Gateway.paymentStatus(rejectedId)).isEqualTo("Declined");

    Report.title("7. Event flow seen by notification-service (docker compose logs)");
    Map<String, Set<String>> expected =
        Map.of(
            chargerId, Set.of("charger.registered", "charger.updated"),
            confirmedId,
                Set.of("booking.created", "payment.authorized", "booking.confirmed",
                    "booking.cancelled", "payment.voided"),
            rejectedId, Set.of("booking.created", "payment.declined", "booking.rejected"));
    await()
        .atMost(Duration.ofSeconds(15))
        .untilAsserted(
            () -> {
              Map<String, Set<String>> seen = notifiedTypes(expected.keySet());
              expected.forEach(
                  (id, types) -> assertThat(seen.get(id)).as("events about %s", id)
                      .containsAll(types));
            });
    for (String line : Stack.logs("notification-service", null)) {
      if (line.contains("NOTIFY ") && expected.keySet().stream().anyMatch(line::contains)) {
        Report.line("  " + timeOf(line) + " " + line.substring(line.indexOf("NOTIFY ") + 7));
      }
    }
  }

  /** Event types that notification-service logged for each id. */
  private static Map<String, Set<String>> notifiedTypes(Set<String> ids) {
    Pattern type = Pattern.compile("NOTIFY by=\\S+ type=(\\S+)");
    Map<String, Set<String>> seen = new TreeMap<>();
    ids.forEach(id -> seen.put(id, new TreeSet<>()));
    for (String line : Stack.logs("notification-service", null)) {
      Matcher m = type.matcher(line);
      if (m.find()) {
        ids.stream().filter(line::contains).forEach(id -> seen.get(id).add(m.group(1)));
      }
    }
    return seen;
  }

  /**
   * RabbitMQ topology: topic exchange ev.events and its bindings, the dead-letter exchange ev.dlx,
   * and every queue with its consumers, counters and arguments (x-dead-letter-exchange).
   */
  @Test
  @Order(4)
  @DisplayName("queues: exchanges, bindings, queues and DLQs")
  void queues() {
    Map<String, Set<String>> bindings = new TreeMap<>();
    for (String exchange : List.of("ev.events", "ev.dlx")) {
      Report.title("Bindings of exchange " + exchange);
      for (JsonNode binding : RabbitMq.bindings(exchange)) {
        String key = binding.path("routing_key").asText();
        String queue = binding.path("destination").asText();
        Report.line("  " + exchange + " --[" + key + "]--> " + queue);
        bindings.computeIfAbsent(exchange + " -> " + queue, k -> new TreeSet<>()).add(key);
      }
    }
    Report.title("Queues");
    Map<String, JsonNode> queues = new TreeMap<>();
    for (JsonNode queue : RabbitMq.queues()) {
      JsonNode stats = queue.path("message_stats");
      JsonNode arguments = queue.path("arguments");
      Report.printf(
          "  %-30s consumers=%s  ready=%s  published=%s  delivered=%s  acked=%s%s",
          queue.path("name").asText(),
          queue.path("consumers").asText(),
          queue.path("messages_ready").asText(),
          stats.path("publish").asText("0"),
          stats.path("deliver_get").asText("0"),
          stats.path("ack").asText("0"),
          arguments.isEmpty() ? "" : "  args=" + arguments);
      queues.put(queue.path("name").asText(), queue);
    }

    assertThat(bindings)
        .containsEntry("ev.events -> billing.booking-events",
            Set.of("booking.created", "booking.cancelled"))
        .containsEntry("ev.events -> booking.payment-events", Set.of("payment.*"))
        .containsEntry("ev.events -> notifications", Set.of("#"));
    for (String work : List.of("billing.booking-events", "booking.payment-events", "notifications")) {
      assertThat(bindings).containsEntry("ev.dlx -> " + work + ".dlq", Set.of(work));
      JsonNode queue = queues.get(work);
      assertThat(queue).as("queue %s", work).isNotNull();
      assertThat(queue.path("arguments").path("x-dead-letter-exchange").asText())
          .isEqualTo("ev.dlx");
      assertThat(queue.path("consumers").asInt()).as("consumers of %s", work).isPositive();
      assertThat(queues).containsKey(work + ".dlq");
    }
    assertThat(queues.get("billing.booking-events.dlq").path("consumers").asInt())
        .as("booking-service listens to billing's DLQ")
        .isPositive();
  }

  /**
   * Load balancing over scaled replicas: server-side in Traefik (who answers GET /api/chargers)
   * and client-side inside the services (who serves each hop of /api/trace).
   */
  @Test
  @Order(5)
  @DisplayName("balance: server-side (Traefik) and client-side (LoadBalancer) balancing")
  void balance() {
    int n = 30;
    Report.title("Scale catalog-service to 3 and billing-service to 2 replicas");
    Stack.scale(Map.of("catalog-service", 3, "billing-service", 2));

    Report.title("Server-side LB: " + n + " x GET /api/chargers through Traefik");
    Map<String, Integer> byReplica = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      Resp r = Gateway.listChargers();
      assertThat(r.status()).isEqualTo(200);
      byReplica.merge(r.instance(), 1, Integer::sum);
    }
    byReplica.forEach((k, v) -> Report.printf("  %-36s %3d  %s", k + " (HTTP 200)", v, bar(v)));
    assertThat(byReplica).as("Traefik round-robin over all catalog replicas").hasSize(3);

    Report.title("Client-side LB: " + n + " x GET /api/trace (booking -> billing -> catalog)");
    Map<String, Map<String, Integer>> byService = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      Resp r = Gateway.trace("lb", 10);
      assertThat(r.status()).isEqualTo(200);
      for (JsonNode hop : r.list("hops")) {
        byService
            .computeIfAbsent(hop.path("service").asText(), k -> new TreeMap<>())
            .merge(hop.path("instance").asText(), 1, Integer::sum);
      }
    }
    for (String service : List.of("booking-service", "billing-service", "catalog-service")) {
      String chooser =
          service.equals("booking-service") ? "Traefik" : "caller's client-side round-robin";
      Report.line("  " + service + " (chosen by " + chooser + "):");
      byService
          .getOrDefault(service, Map.of())
          .forEach((replica, v) -> Report.printf("    %-30s %3d  %s", replica, v, bar(v)));
    }
    assertThat(byService.get("billing-service")).as("billing replicas used").hasSize(2);
    assertThat(byService.get("catalog-service")).as("catalog replicas used").hasSizeGreaterThan(1);
  }

  /**
   * Competing consumers: n PATCH calls produce n charger.updated events on the queue
   * "notifications"; each event is handled by exactly one notification-service replica.
   */
  @Test
  @Order(6)
  @DisplayName("consumers: competing consumers on one RabbitMQ queue")
  void consumers() {
    int n = 30;
    Report.title("Scale notification-service to 2 replicas");
    Stack.scale(Map.of("notification-service", 2));

    String since = Stack.logsSince();
    Report.title(n + " x PATCH /api/chargers/ch-003 -> " + n + " charger.updated events");
    for (int i = 0; i < n; i++) {
      assertThat(Gateway.updateCharger("ch-003", object("tariff_per_kwh", 8.0 + i / 100.0))
          .status()).isEqualTo(200);
    }
    Pattern handledBy = Pattern.compile("NOTIFY by=(\\S+) type=charger\\.updated .*ch-003");
    Map<String, Integer> byReplica = new TreeMap<>();
    await()
        .atMost(Duration.ofSeconds(15))
        .until(
            () -> {
              byReplica.clear();
              for (String line : Stack.logs("notification-service", since)) {
                Matcher m = handledBy.matcher(line);
                if (m.find()) {
                  byReplica.merge(m.group(1), 1, Integer::sum);
                }
              }
              return byReplica.values().stream().mapToInt(Integer::intValue).sum() >= n;
            });
    Gateway.updateCharger("ch-003", object("tariff_per_kwh", 8.0)); // restore the seed tariff

    Report.title("Messages handled per notification-service replica (queue 'notifications')");
    byReplica.forEach((replica, v) -> Report.printf("  %-30s %3d  %s", replica, v, bar(v)));
    int total = byReplica.values().stream().mapToInt(Integer::intValue).sum();
    Report.line("  total " + total + " of " + n);
    assertThat(total).as("each event handled exactly once").isEqualTo(n);
    assertThat(byReplica).as("both replicas compete for the queue").hasSize(2);
  }

  /** One request made while watching a failover: when, result, duration, replica. */
  record Sample(double at, int status, double millis, String replica) {}

  /**
   * Failover: SIGKILL one catalog replica (no graceful deregistration) and, in parallel, watch (a)
   * Consul removing it from the healthy instances, (b) requests through Traefik and (c) requests
   * along the client-side path, where ServiceClient retries on another replica.
   */
  @Test
  @Order(7)
  @DisplayName("failover: kill a catalog replica, watch Consul and both call paths")
  void failover() {
    double seconds = 12.0;
    Stack.scale(Map.of("catalog-service", 3));
    List<String> containers = Stack.replicas("catalog-service");
    String victim = containers.get(containers.size() - 1); // e.g. evcharge-catalog-service-3
    String victimName = victim.replaceFirst("^evcharge-", ""); // name in Consul and in the logs
    Report.title("Before");
    Report.line(
        "  healthy catalog-service in Consul: " + Consul.healthyReplicas("catalog-service"));

    String since = Stack.logsSince();
    List<Sample> viaGateway = new ArrayList<>();
    List<Sample> viaClientLb = new ArrayList<>();
    AtomicReference<Double> removedAfter = new AtomicReference<>();
    try {
      Report.title("docker kill " + victim + "  (SIGKILL: no graceful deregistration)");
      Report.line("  " + Stack.docker("kill", victim));
      double t0 = now();

      // (a) Consul, 4 times a second: when does the health check drop the victim?
      Thread consulWatch =
          repeat(t0, seconds, 0.25, () -> {
            boolean listed = Consul.healthyReplicas("catalog-service").contains(victimName);
            if (!listed && removedAfter.get() == null) {
              removedAfter.set(now() - t0);
            }
          });
      // (b) server-side path: GET /api/chargers through Traefik (the gateway does not retry)
      Thread gatewayWatch =
          repeat(t0, seconds, 0.3, () -> {
            double at = now() - t0;
            Resp r = Http.get(Apis.GATEWAY + "/api/chargers", 5);
            viaGateway.add(new Sample(at, r.status(), r.millis(), r.instance()));
          });
      // (c) client-side path: GET /api/trace; billing-service picks the catalog replica itself
      Thread clientWatch =
          repeat(t0, seconds, 0.2, () -> {
            double at = now() - t0;
            Resp r = Gateway.trace("failover", 5);
            String catalogReplica = "-";
            for (JsonNode hop : r.list("hops")) {
              if ("catalog-service".equals(hop.path("service").asText())) {
                catalogReplica = hop.path("instance").asText();
              }
            }
            viaClientLb.add(new Sample(at, r.status(), r.millis(), catalogReplica));
          });
      joinAll(consulWatch, gatewayWatch, clientWatch);
    } finally {
      Report.title("docker start " + victim + "  (replica comes back and re-registers)");
      Report.line("  " + Stack.docker("start", victim));
      Stack.awaitSteady();
      Report.line(
          "  healthy catalog-service in Consul: " + Consul.healthyReplicas("catalog-service"));
    }

    Report.title("Traefik path: GET /api/chargers (server-side LB, no retry)");
    for (Sample s : viaGateway) {
      Report.printf("  t=%5.2fs  HTTP %3d %5.0f ms  %s", s.at(), s.status(), s.millis(),
          s.replica());
    }
    Report.title(
        "Client-side path: GET /api/trace (booking -> billing -> catalog, retry on the next"
            + " instance)");
    for (Sample s : viaClientLb) {
      Report.printf("  t=%5.2fs  HTTP %3d %5.0f ms  catalog=%s", s.at(), s.status(), s.millis(),
          s.replica());
    }

    // ServiceClient logs "call <replica>/<path> failed: ..." before retrying on another replica.
    List<String> retries = new ArrayList<>();
    for (String line : Stack.logs("billing-service", since)) {
      if (line.contains("call " + victimName + "/")) {
        retries.add(timeOf(line) + " " + line.substring(line.indexOf("call ")));
      }
    }
    retries.sort(null);
    Report.title("billing-service log: calls to the dead replica that were retried elsewhere");
    retries.forEach(line -> Report.line("  " + line));

    long gatewayFailed = viaGateway.stream().filter(s -> s.status() != 200).count();
    long clientFailed = viaClientLb.stream().filter(s -> s.status() != 200).count();
    Report.line(
        removedAfter.get() != null
            ? String.format(
                "%n  Consul health check removed %s from passing instances after %.2f s",
                victimName, removedAfter.get())
            : "\n  victim still listed as healthy");
    Report.line(
        "  /api/chargers (Traefik, no retry) failed: " + gatewayFailed + " of "
            + viaGateway.size());
    Report.line(
        "  /api/trace (client-side LB with retry) failed: " + clientFailed + " of "
            + viaClientLb.size() + "; retried after hitting " + victimName + ": "
            + retries.size());

    assertThat(removedAfter.get()).as("Consul drops the dead replica").isNotNull();
    assertThat(clientFailed).as("client-side retries hide the dead replica").isZero();
    double settled = removedAfter.get() + 3; // Traefik polls Consul every 2 s
    assertThat(viaGateway.stream().filter(s -> s.at() > settled).map(Sample::status))
        .as("Traefik stops routing to the dead replica once Consul dropped it")
        .isNotEmpty()
        .containsOnly(200);
  }

  /**
   * Circuit breaker (Resilience4j in booking-service's ServiceClient, one breaker per target).
   * With billing paused, POST /api/bookings first waits for timeouts, then finds no healthy
   * instance; after 3 failures the breaker is Open and calls fail at once without network. After
   * unpause and 10 s it lets one probe call through (Half-open), which succeeds -> Closed.
   */
  @Test
  @Order(8)
  @DisplayName("breaker: pause billing, watch the circuit breaker in booking-service")
  void breaker() {
    int day = Slot.randomDay(400, 300);
    List<String> billing = Stack.replicas("billing-service");
    List<Resp> attempts = new ArrayList<>();

    Report.title("Billing healthy");
    attempts.add(breakerAttempt(day, 0));
    try {
      Report.title("docker pause " + String.join(" ", billing) + "  (billing hangs: timeouts)");
      Report.line("  " + Stack.docker(prepend("pause", billing)));
      for (int i = 1; i <= 8; i++) {
        attempts.add(breakerAttempt(day, i));
      }
    } finally {
      Report.title(
          "docker unpause billing; wait 11 s (> wait duration in open state 10 s) -> half-open"
              + " -> closed");
      Report.line("  " + Stack.docker(prepend("unpause", billing)));
    }
    sleep(11);
    for (int i = 9; i <= 11; i++) {
      attempts.add(breakerAttempt(day, i));
    }
    Stack.awaitSteady();

    assertThat(attempts.get(0).status()).as("#0 billing healthy").isEqualTo(201);
    List<Resp> paused = attempts.subList(1, 9);
    assertThat(paused).extracting(Resp::status).as("#1-8 billing paused").containsOnly(503);
    List<Resp> open = paused.stream().filter(r -> errorOf(r).contains("circuit open")).toList();
    assertThat(open).as("breaker opened and fails fast").isNotEmpty();
    assertThat(open).allSatisfy(r -> assertThat(r.millis()).isLessThan(500));
    assertThat(attempts.subList(9, 12))
        .extracting(Resp::status)
        .as("#9-11 after unpause: half-open probe succeeds, breaker closed")
        .containsOnly(201);
  }

  /** One POST /api/bookings (needs a billing quote) with its duration and outcome. */
  private static Resp breakerAttempt(int day, int i) {
    Resp r = Gateway.createBooking("ch-001", "drv-cb", Slot.of(day + i, 10, 1));
    Object outcome =
        r.text("error") != null
            ? r.text("error")
            : r.text("booking.status") != null ? r.text("booking.status") : r.body();
    Report.printf(
        "  #%2d HTTP %d in %6.0f ms via %-18s %s", i, r.status(), r.millis(), r.instance(),
        outcome);
    return r;
  }

  private static String errorOf(Resp r) {
    return r.text("error") == null ? "" : r.text("error");
  }

  /** Runs {@code body} every {@code period} s in a new thread until t0 + seconds. */
  private static Thread repeat(double t0, double seconds, double period, Runnable body) {
    Thread thread =
        new Thread(() -> {
          while (now() - t0 < seconds) {
            body.run();
            sleep(period);
          }
        });
    thread.start();
    return thread;
  }

  private static void joinAll(Thread... threads) {
    for (Thread thread : threads) {
      try {
        thread.join();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static String[] prepend(String first, List<String> rest) {
    List<String> all = new ArrayList<>(List.of(first));
    all.addAll(rest);
    return all.toArray(new String[0]);
  }
}
