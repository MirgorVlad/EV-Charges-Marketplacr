import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Demo client for the EV-charging marketplace, lab 2 (single file, JDK only).
 *
 * <p>Run from the lab folder: {@code java demo/Demo.java <command> [arg]}.
 *
 * <p>The client runs on the host, so it can reach only the ports published in docker-compose.yml:
 *
 * <pre>
 *   API gateway (Traefik)     http://localhost:8080/api/...   -> the four microservices
 *   Consul HTTP API           http://localhost:8500/v1/...    -> service registry, health checks
 *   Traefik API               http://localhost:8090/api/...   -> routers and server pools
 *   RabbitMQ management API   http://localhost:15672/api/...  -> exchange, queues (ev/ev)
 *   docker / docker compose   command line                    -> logs, scale, kill, pause
 * </pre>
 *
 * <p>Commands:
 *
 * <pre>
 *   status           Consul registry + Traefik routes (discovery, gateway)
 *   trace [msg]      synchronous chain gateway -> booking -> billing -> catalog
 *   saga             entity created/changed -> events -> consumers; booking saga
 *   balance [n]      server-side (Traefik) and client-side (LoadBalancer) balancing
 *   consumers [n]    competing consumers on one RabbitMQ queue
 *   failover         kill a catalog replica, watch Consul and both call paths
 *   breaker          pause billing, watch the circuit breaker in booking-service
 *   queues           RabbitMQ exchange, bindings and queues
 * </pre>
 *
 * <p>Layout of this file: (1) one method per external API call, grouped by who is called;
 * (2) lab 2 commands; (3) printing helpers; (4) HTTP and JSON plumbing.
 */
public class Demo {

  static final String GATEWAY = "http://localhost:8080";
  static final String CONSUL = "http://localhost:8500";
  static final String TRAEFIK = "http://localhost:8090";
  static final String RABBIT = "http://localhost:15672";
  static final String RABBIT_LOGIN = "ev:ev";

  static final List<String> SERVICES =
      List.of("catalog-service", "booking-service", "billing-service", "notification-service");

  /** Folder with docker-compose.yml; every docker compose command runs there. */
  static final Path LAB_DIR =
      Files.exists(Path.of("docker-compose.yml"))
          ? Path.of("").toAbsolutePath()
          : Path.of("..").toAbsolutePath().normalize();

  static final Random RANDOM = new Random();

  public static void main(String[] args) {
    if (args.length == 0) {
      System.err.println(
          "usage: java demo/Demo.java status|trace|saga|balance|consumers|failover|breaker|queues"
              + " [arg]");
      System.exit(2);
    }
    String arg = args.length > 1 ? args[1] : null;
    switch (args[0]) {
      case "status" -> status();
      case "trace" -> trace(arg == null ? "hello" : arg);
      case "saga" -> saga();
      case "balance" -> balance(intArg(arg, 30));
      case "consumers" -> consumers(intArg(arg, 30));
      case "failover" -> failover(12.0);
      case "breaker" -> breaker();
      case "queues" -> queues();
      default -> {
        System.err.println("unknown command " + args[0]);
        System.exit(2);
      }
    }
  }

  static int intArg(String arg, int defaultValue) {
    return arg == null ? defaultValue : Integer.parseInt(arg);
  }

  // ==============================================================================================
  // 1. EXTERNAL APIS: one method per call, grouped by the component that answers it
  // ==============================================================================================

  /**
   * Microservice endpoints. Every call goes to the API gateway (Traefik, localhost:8080): Traefik
   * matches the path prefix against the routes it built from the Consul tags, then forwards the
   * request to one healthy replica of that service (round-robin). The replica that answered is in
   * the X-Instance response header.
   */
  static final class Gateway {

    // ---------- catalog-service (route PathPrefix(`/api/chargers`)), database "catalog"

    /** GET /api/chargers: list of charge points. */
    static Resp listChargers() {
      return Http.get(GATEWAY + "/api/chargers");
    }

    /**
     * POST /api/chargers: catalog-service inserts the charger and, in the same DB transaction,
     * writes a charger.registered event to its outbox table; the outbox relay then publishes it to
     * the topic exchange ev.events.
     */
    static Resp createCharger(Map<String, Object> charger) {
      return Http.post(GATEWAY + "/api/chargers", charger);
    }

    /** PATCH /api/chargers/{id}: changes the tariff or status; emits charger.updated (outbox). */
    static Resp updateCharger(String chargerId, Map<String, Object> changes) {
      return Http.patch(GATEWAY + "/api/chargers/" + chargerId, changes);
    }

    // ---------- booking-service (routes /api/bookings, /api/trace), database "booking"

    /**
     * POST /api/bookings: starts the booking saga (T1).
     *
     * <ol>
     *   <li>Synchronous HTTP calls, target replicas found in Consul (client-side LB):
     *       catalog-service {@code GET /api/chargers/{id}} (does it exist, is it available?) and
     *       billing-service {@code GET /api/quotes} (price; billing calls catalog for the tariff).
     *   <li>One local transaction: reservation in status Pending + booking.created in the outbox.
     * </ol>
     *
     * <p>Returns 201 with the booking, the quote and the event id, or 409 if the slot overlaps.
     * Billing reacts asynchronously (T2), booking then becomes Confirmed or Rejected (T3).
     */
    static Resp createBooking(String chargerId, String driverId, Slot slot) {
      Map<String, Object> body =
          Json.object(
              "charger_id", chargerId,
              "driver_id", driverId,
              "start_at", slot.start(),
              "end_at", slot.end());
      return Http.post(GATEWAY + "/api/bookings", body, 15);
    }

    /** GET /api/bookings/{id}: reservation state (Pending, Confirmed, Rejected, Cancelled). */
    static Resp getBooking(String bookingId) {
      return Http.get(GATEWAY + "/api/bookings/" + bookingId);
    }

    /**
     * POST /api/bookings/{id}/cancel: the driver cancels; booking-service sets Cancelled and emits
     * booking.cancelled, on which billing-service voids the hold (payment.voided).
     */
    static Resp cancelBooking(String bookingId) {
      return Http.post(GATEWAY + "/api/bookings/" + bookingId + "/cancel", null);
    }

    /**
     * GET /api/trace?msg=...: synchronous chain gateway -> booking -> billing -> catalog. Each
     * service appends itself to the message and calls the next one, found in Consul.
     */
    static Resp trace(String message) {
      return Http.get(GATEWAY + "/api/trace?msg=" + message);
    }

    // ---------- billing-service (routes /api/quotes, /api/payments), database "billing"

    /** GET /api/payments?booking_id=...: holds of a booking (Authorized, Declined, Voided). */
    static Resp payments(String bookingId) {
      return Http.get(GATEWAY + "/api/payments?booking_id=" + bookingId);
    }
  }

  /** Consul HTTP API (localhost:8500): the registry every replica registers itself in. */
  static final class Consul {

    /**
     * GET /v1/health/service/{name}: registered instances of a service with their health checks.
     * With {@code ?passing=true} only healthy ones are returned: exactly the list the services use
     * for client-side load balancing.
     */
    static List<Map<String, Object>> instances(String service, boolean onlyHealthy) {
      String url = CONSUL + "/v1/health/service/" + service + (onlyHealthy ? "?passing=true" : "");
      return Http.get(url).list("");
    }

    /** Replica names (Meta "instance", e.g. catalog-service-2) of the healthy instances. */
    static List<String> healthyReplicas(String service) {
      List<String> names = new ArrayList<>();
      for (Map<String, Object> entry : instances(service, true)) {
        names.add(str(Json.at(entry, "Service.Meta.instance")));
      }
      names.sort(null);
      return names;
    }
  }

  /** Traefik API (localhost:8090): what the gateway built from the Consul catalog. */
  static final class Traefik {

    /** GET /api/http/routers: routing rules (PathPrefix ...) and the service each one targets. */
    static List<Map<String, Object>> routers() {
      return fromConsul(Http.get(TRAEFIK + "/api/http/routers").list(""));
    }

    /** GET /api/http/services: server pools (replica URLs) the gateway balances between. */
    static List<Map<String, Object>> services() {
      return fromConsul(Http.get(TRAEFIK + "/api/http/services").list(""));
    }

    /** Keeps entries made by the Consul Catalog provider (drops Traefik's internal ones). */
    private static List<Map<String, Object>> fromConsul(List<Map<String, Object>> entries) {
      return entries.stream().filter(e -> "consulcatalog".equals(e.get("provider"))).toList();
    }
  }

  /** RabbitMQ management API (localhost:15672, basic auth ev/ev); vhost "/" is %2F in URLs. */
  static final class RabbitMq {

    /** GET /api/exchanges/%2F/{exchange}/bindings/source: queues bound to it and routing keys. */
    static List<Map<String, Object>> bindings(String exchange) {
      return Http.getWithLogin(RABBIT + "/api/exchanges/%2F/" + exchange + "/bindings/source", 10)
          .list("");
    }

    /** GET /api/queues/%2F: every queue with consumers, depth, message stats and arguments. */
    static List<Map<String, Object>> queues() {
      return Http.getWithLogin(RABBIT + "/api/queues/%2F", 10).list("");
    }
  }

  /** docker and docker compose command line, run in the lab folder (compose project "evcharge"). */
  static final class Docker {

    /** {@code docker compose <args>}; returns the combined output. */
    static String compose(String... args) {
      return run(concat(List.of("docker", "compose"), args));
    }

    /** {@code docker <args>}; returns the output on one line. */
    static String docker(String... args) {
      return String.join(" ", run(concat(List.of("docker"), args)).trim().split("\\s+"));
    }

    /** Container names of a service's replicas, e.g. [evcharge-catalog-service-1, ...]. */
    static List<String> replicas(String service) {
      String out =
          docker(
              "ps",
              "--filter", "label=com.docker.compose.service=" + service,
              "--filter", "label=com.docker.compose.project=evcharge",
              "--format", "{{.Names}}");
      List<String> names = new ArrayList<>(Arrays.asList(out.split(" ")));
      names.removeIf(String::isBlank);
      names.sort(null);
      return names;
    }

    /**
     * {@code docker compose logs --no-log-prefix [--since <time>] <service>}: log lines of all
     * replicas of the service; each line starts with "yyyy-MM-dd HH:mm:ss.SSS".
     */
    static List<String> logs(String service, String since) {
      List<String> args = new ArrayList<>(List.of("logs", "--no-log-prefix"));
      if (since != null) {
        args.addAll(List.of("--since", since));
      }
      args.add(service);
      return List.of(compose(args.toArray(new String[0])).split("\n"));
    }

    private static String run(List<String> command) {
      try {
        Process p =
            new ProcessBuilder(command)
                .directory(LAB_DIR.toFile())
                .redirectErrorStream(true)
                .start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        p.waitFor();
        return out;
      } catch (IOException | InterruptedException e) {
        return String.valueOf(e);
      }
    }

    private static List<String> concat(List<String> head, String... tail) {
      List<String> all = new ArrayList<>(head);
      all.addAll(Arrays.asList(tail));
      return all;
    }
  }

  // ==============================================================================================
  // 2. LAB 2 COMMANDS
  // ==============================================================================================

  /**
   * Discovery and gateway: every replica registered itself in Consul (with a /health check and
   * Traefik tags); Traefik turned those registrations into routes and server pools.
   */
  static void status() {
    title("docker compose ps");
    System.out.println(
        Docker.compose("ps", "--format", "table {{.Name}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"));

    title("Consul registry: GET /v1/health/service/<name>");
    for (String service : SERVICES) {
      List<Map<String, Object>> instances = Consul.instances(service, false);
      System.out.println(service + ": " + instances.size() + " instance(s)");
      for (Map<String, Object> entry : instances) {
        Map<String, Object> registration = Json.map(entry.get("Service"));
        List<String> checks = new ArrayList<>();
        for (Map<String, Object> check : Json.objects(entry.get("Checks"))) {
          if (!str(check.get("ServiceID")).isEmpty()) { // skip the node-level check of the agent
            checks.add(str(check.get("Status")));
          }
        }
        List<String> routeTags = new ArrayList<>();
        for (Object tag : Json.list(registration.get("Tags"))) {
          if (tag.toString().contains("rule")) {
            routeTags.add("'" + tag + "'");
          }
        }
        System.out.printf(
            "  - %-24s %s:%s  health=%s  tags=%s%n",
            Json.map(registration.get("Meta")).getOrDefault("instance", registration.get("ID")),
            registration.get("Address"),
            registration.get("Port"),
            String.join(",", checks),
            routeTags);
      }
    }

    title("Traefik (api-gateway): GET /api/http/services and /api/http/routers");
    for (Map<String, Object> service : Traefik.services()) {
      List<String> servers = new ArrayList<>();
      for (Map<String, Object> server : Json.objects(Json.at(service, "loadBalancer.servers"))) {
        servers.add("'" + server.get("url") + "'");
      }
      servers.sort(null);
      System.out.println(service.get("name") + ": " + servers);
    }
    for (Map<String, Object> router : Traefik.routers()) {
      System.out.println(
          "router " + router.get("name") + ": rule=" + router.get("rule")
              + " -> " + router.get("service"));
    }
  }

  /** Synchronous communication: the message passes gateway -> booking -> billing -> catalog. */
  static void trace(String message) {
    title("GET " + GATEWAY + "/api/trace?msg=" + message);
    Resp r = Gateway.trace(message);
    System.out.println("HTTP " + r.status() + "; X-Instance: " + r.instance());
    System.out.println("message: " + r.text("message"));
    int i = 1;
    for (Map<String, Object> hop : r.list("hops")) {
      System.out.printf(
          "hop %d: %s [%s @ %s]%n",
          i++, hop.get("service"), hop.get("instance"), hop.get("address"));
      System.out.println("        received: " + hop.get("protocol") + " from " + hop.get("caller"));
      if (hop.containsKey("next")) {
        System.out.println("        next:     " + hop.get("next"));
      }
    }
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
  static void saga() {
    String chargerId = "ch-demo-" + (Instant.now().getEpochSecond() % 100000);
    int day = 10 + RANDOM.nextInt(290); // a random future day, so reruns do not collide (409)

    title("1. Create an entity (Catalog): charger.registered goes to RabbitMQ");
    Resp r =
        Gateway.createCharger(
            Json.object(
                "id", chargerId,
                "host_id", "host-mykola",
                "title", "Приватний будинок, Ірпінь",
                "address", "Ірпінь, вул. Університетська, 5",
                "connector_type", "Type2",
                "power_kw", 22,
                "tariff_per_kwh", 10.0));
    printCall(r);
    System.out.println("  charger=" + r.text("id") + " event_id=" + r.text("event_id"));

    title("2. Modify the entity: charger.updated goes to RabbitMQ");
    r = Gateway.updateCharger(chargerId, Json.object("tariff_per_kwh", 11.5));
    printCall(r);
    System.out.println(
        "  tariff_per_kwh=" + r.text("tariff_per_kwh") + " event_id=" + r.text("event_id"));

    title("3. Booking: sync calls (catalog, billing->catalog), then booking.created -> saga");
    Slot evening = Slot.of(day, 18, 2);
    double t0 = now();
    r = Gateway.createBooking(chargerId, "drv-taras", evening);
    printCall(r);
    String confirmedId = r.text("booking.id");
    System.out.println("  sync calls: " + r.get("sync_calls"));
    System.out.println(
        "  quote: " + r.text("quote.estimated_kwh") + " kWh x " + r.text("quote.tariff_per_kwh")
            + " + fee " + r.text("quote.booking_fee") + " = " + r.text("quote.total")
            + " " + r.text("quote.currency"));
    System.out.println(
        "  booking " + confirmedId + ": status right after POST = " + r.text("booking.status"));
    String status = waitForStatus(confirmedId, "Confirmed", 10);
    System.out.printf(
        "  after payment.authorized -> status = %s (%.2f s after POST)%n", status, now() - t0);

    title("4. Overlapping slot on the same charger is refused");
    r = Gateway.createBooking(chargerId, "drv-oksana", evening);
    printCall(r);
    System.out.println("  detail: " + r.text("detail"));

    title("5. Expensive booking: billing declines the hold -> compensation (booking Rejected)");
    r = Gateway.createBooking("ch-002", "drv-oksana", Slot.of(day, 8, 8)); // 8 h of 50 kW
    printCall(r);
    if (r.status() == 409) { // slot taken by an earlier run: take the next day
      r = Gateway.createBooking("ch-002", "drv-oksana", Slot.of(day + 1, 8, 8));
      printCall(r);
    }
    String rejectedId = r.text("booking.id");
    System.out.println("  quote total = " + r.text("quote.total") + " UAH (limit 1500)");
    System.out.println(
        "  booking " + rejectedId + ": final status = "
            + waitForStatus(rejectedId, "Rejected", 10));

    title("6. Cancel the confirmed booking: booking.cancelled -> billing voids the hold");
    printCall(Gateway.cancelBooking(confirmedId));
    sleep(1.5);
    for (String bookingId : List.of(confirmedId, rejectedId)) {
      for (Map<String, Object> payment : Gateway.payments(bookingId).list("items")) {
        System.out.println(
            "  payment for " + bookingId + ": " + payment.get("status") + " "
                + payment.get("amount") + " " + payment.get("currency")
                + (payment.get("reason") != null ? " reason=" + payment.get("reason") : ""));
      }
    }

    title("7. Event flow seen by notification-service (docker compose logs)");
    sleep(1.0);
    List<String> ids = List.of(chargerId, confirmedId, rejectedId);
    for (String line : Docker.logs("notification-service", null)) {
      if (line.contains("NOTIFY ") && ids.stream().anyMatch(line::contains)) {
        System.out.println("  " + timeOf(line) + " " + line.substring(line.indexOf("NOTIFY ") + 7));
      }
    }
  }

  /**
   * Load balancing over scaled replicas: server-side in Traefik (who answers GET /api/chargers)
   * and client-side inside the services (who serves each hop of /api/trace).
   */
  static void balance(int n) {
    title("Server-side LB: " + n + " x GET /api/chargers through Traefik");
    Map<String, Integer> byReplica = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      Resp r = Gateway.listChargers();
      byReplica.merge(r.instance() + " (HTTP " + r.status() + ")", 1, Integer::sum);
    }
    byReplica.forEach((k, v) -> System.out.printf("  %-36s %3d  %s%n", k, v, bar(v)));

    title("Client-side LB: " + n + " x GET /api/trace (booking -> billing -> catalog)");
    Map<String, Map<String, Integer>> byService = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      for (Map<String, Object> hop : Gateway.trace("lb").list("hops")) {
        byService
            .computeIfAbsent(str(hop.get("service")), k -> new TreeMap<>())
            .merge(str(hop.get("instance")), 1, Integer::sum);
      }
    }
    for (String service : List.of("booking-service", "billing-service", "catalog-service")) {
      String chooser =
          service.equals("booking-service") ? "Traefik" : "caller's client-side round-robin";
      System.out.println("  " + service + " (chosen by " + chooser + "):");
      byService
          .getOrDefault(service, Map.of())
          .forEach((replica, v) -> System.out.printf("    %-30s %3d  %s%n", replica, v, bar(v)));
    }
  }

  /**
   * Competing consumers: n PATCH calls produce n charger.updated events on the queue
   * "notifications"; every replica of notification-service reads that queue and each event is
   * handled by exactly one of them (counted from the "NOTIFY by=..." log lines).
   */
  static void consumers(int n) {
    String since = logsSince();
    title(n + " x PATCH /api/chargers/ch-003 -> " + n + " charger.updated events");
    for (int i = 0; i < n; i++) {
      Gateway.updateCharger("ch-003", Json.object("tariff_per_kwh", 8.0 + i / 100.0));
    }
    sleep(3);

    Pattern handledBy = Pattern.compile("NOTIFY by=(\\S+) type=charger\\.updated");
    Map<String, Integer> byReplica = new TreeMap<>();
    for (String line : Docker.logs("notification-service", since)) {
      Matcher m = handledBy.matcher(line);
      if (m.find()) {
        byReplica.merge(m.group(1), 1, Integer::sum);
      }
    }
    title("Messages handled per notification-service replica (queue 'notifications')");
    byReplica.forEach((replica, v) -> System.out.printf("  %-30s %3d  %s%n", replica, v, bar(v)));
    System.out.println(
        "  total " + byReplica.values().stream().mapToInt(Integer::intValue).sum() + " of " + n);
  }

  /** One request made while watching a failover: when, result, duration, replica. */
  record Sample(double at, int status, double millis, String replica) {}

  /**
   * Failover: SIGKILL one catalog replica (no graceful deregistration) and, in parallel, watch
   * (a) Consul removing it from the healthy instances, (b) requests through Traefik and (c)
   * requests along the client-side path, where ServiceClient retries on another replica.
   */
  static void failover(double seconds) {
    List<String> containers = Docker.replicas("catalog-service");
    String victim = containers.get(containers.size() - 1); // e.g. evcharge-catalog-service-3
    String victimName = victim.replaceFirst("^evcharge-", ""); // name in Consul and in the logs
    title("Before");
    System.out.println(
        "  healthy catalog-service in Consul: " + Consul.healthyReplicas("catalog-service"));

    String since = logsSince();
    title("docker kill " + victim + "  (SIGKILL: no graceful deregistration)");
    System.out.println("  " + Docker.docker("kill", victim));
    double t0 = now();

    // (a) Consul, 4 times a second: when does the health check drop the victim?
    AtomicReference<Double> removedAfter = new AtomicReference<>();
    Thread consulWatch =
        repeat(t0, seconds, 0.25, () -> {
          boolean listed = Consul.healthyReplicas("catalog-service").contains(victimName);
          if (!listed && removedAfter.get() == null) {
            removedAfter.set(now() - t0);
          }
        });
    // (b) server-side path: GET /api/chargers through Traefik (the gateway does not retry)
    List<Sample> viaGateway = new ArrayList<>();
    Thread gatewayWatch =
        repeat(t0, seconds, 0.3, () -> {
          double at = now() - t0;
          Resp r = Http.get(GATEWAY + "/api/chargers", 5); // Gateway.listChargers(), 5 s timeout
          viaGateway.add(new Sample(at, r.status(), (now() - t0 - at) * 1000, r.instance()));
        });
    // (c) client-side path: GET /api/trace; billing-service picks the catalog replica itself
    List<Sample> viaClientLb = new ArrayList<>();
    Thread clientWatch =
        repeat(t0, seconds, 0.2, () -> {
          double at = now() - t0;
          Resp r = Http.get(GATEWAY + "/api/trace?msg=failover", 5); // Gateway.trace(), 5 s
          String catalogReplica = "-";
          for (Map<String, Object> hop : r.list("hops")) {
            if ("catalog-service".equals(hop.get("service"))) {
              catalogReplica = str(hop.get("instance"));
            }
          }
          viaClientLb.add(new Sample(at, r.status(), (now() - t0 - at) * 1000, catalogReplica));
        });
    joinAll(consulWatch, gatewayWatch, clientWatch);

    title("Traefik path: GET /api/chargers (server-side LB, no retry)");
    for (Sample s : viaGateway) {
      System.out.printf("  t=%5.2fs  HTTP %3d %5.0f ms  %s%n", s.at(), s.status(), s.millis(),
          s.replica());
    }
    title(
        "Client-side path: GET /api/trace (booking -> billing -> catalog, retry on the next"
            + " instance)");
    for (Sample s : viaClientLb) {
      System.out.printf("  t=%5.2fs  HTTP %3d %5.0f ms  catalog=%s%n", s.at(), s.status(),
          s.millis(), s.replica());
    }

    // ServiceClient logs "call <replica>/<path> failed: ..." before retrying on another replica.
    List<String> retries = new ArrayList<>();
    for (String line : Docker.logs("billing-service", since)) {
      if (line.contains("call " + victimName + "/")) {
        retries.add(timeOf(line) + " " + line.substring(line.indexOf("call ")));
      }
    }
    retries.sort(null);
    title("billing-service log: calls to the dead replica that were retried on another instance");
    retries.forEach(line -> System.out.println("  " + line));

    System.out.println(
        removedAfter.get() != null
            ? String.format(
                "%n  Consul health check removed %s from passing instances after %.2f s",
                victimName, removedAfter.get())
            : "\n  victim still listed as healthy");
    System.out.println(
        "  /api/chargers (Traefik, no retry) failed: "
            + viaGateway.stream().filter(s -> s.status() != 200).count()
            + " of " + viaGateway.size());
    System.out.println(
        "  /api/trace (client-side LB with retry) failed: "
            + viaClientLb.stream().filter(s -> s.status() != 200).count()
            + " of " + viaClientLb.size()
            + "; retried after hitting " + victimName + ": " + retries.size());

    title("docker start " + victim + "  (replica comes back and re-registers)");
    System.out.println("  " + Docker.docker("start", victim));
    for (int i = 0; i < 80; i++) { // wait up to 40 s until it is healthy again
      if (Consul.healthyReplicas("catalog-service").contains(victimName)) {
        break;
      }
      sleep(0.5);
    }
    System.out.println(
        "  healthy catalog-service in Consul: " + Consul.healthyReplicas("catalog-service"));
  }

  /**
   * Circuit breaker (Resilience4j in booking-service's ServiceClient, one breaker per target).
   * With billing paused, POST /api/bookings first waits for timeouts, then finds no healthy
   * instance; after 3 failures the breaker is Open and calls fail at once without network. After
   * unpause and 10 s it lets one probe call through (Half-open), which succeeds -> Closed.
   */
  static void breaker() {
    int day = 400 + RANDOM.nextInt(300);
    List<String> billing = Docker.replicas("billing-service");

    title("Billing healthy");
    breakerAttempt(day, 0);

    title("docker pause " + String.join(" ", billing) + "  (billing hangs: requests time out)");
    System.out.println("  " + Docker.docker(prepend("pause", billing)));
    for (int i = 1; i <= 8; i++) {
      breakerAttempt(day, i);
    }

    title(
        "docker unpause billing; wait 11 s (> wait duration in open state 10 s) -> half-open ->"
            + " closed");
    System.out.println("  " + Docker.docker(prepend("unpause", billing)));
    sleep(11);
    for (int i = 9; i <= 11; i++) {
      breakerAttempt(day, i);
    }
  }

  /** One POST /api/bookings (needs a billing quote) with its duration and outcome. */
  static void breakerAttempt(int day, int i) {
    double t = now();
    Resp r = Gateway.createBooking("ch-001", "drv-cb", Slot.of(day + i, 10, 1));
    double millis = (now() - t) * 1000;
    Object outcome =
        r.get("error") != null
            ? r.get("error")
            : r.get("booking.status") != null ? r.get("booking.status") : r.body();
    System.out.printf(
        "  #%2d HTTP %d in %6.0f ms via %-18s %s%n", i, r.status(), millis, r.instance(), outcome);
  }

  /**
   * RabbitMQ topology: topic exchange ev.events with its bindings (routing key -> queue), and
   * every queue with its consumers and message counters.
   */
  static void queues() {
    title("Bindings of topic exchange ev.events");
    for (Map<String, Object> binding : RabbitMq.bindings("ev.events")) {
      System.out.println(
          "  ev.events --[" + binding.get("routing_key") + "]--> " + binding.get("destination"));
    }
    title("Queues");
    for (Map<String, Object> queue : RabbitMq.queues()) {
      Map<String, Object> stats = Json.map(queue.get("message_stats"));
      Map<String, Object> arguments = Json.map(queue.get("arguments"));
      System.out.printf(
          "  %-30s consumers=%s  ready=%s  published=%s  delivered=%s  acked=%s%s%n",
          queue.get("name"),
          queue.get("consumers"),
          queue.get("messages_ready"),
          stats.getOrDefault("publish", 0),
          stats.getOrDefault("deliver_get", 0),
          stats.getOrDefault("ack", 0),
          arguments.isEmpty() ? "" : "  args=" + arguments);
    }
  }

  // ==============================================================================================
  // 3. SHARED HELPERS: slots, waiting, printing, time
  // ==============================================================================================

  /** A booking slot in ISO-8601 with the Kyiv offset, e.g. 2027-01-10T18:00+02:00. */
  record Slot(String start, String end) {

    /** {@code hours} long, starting at {@code hour}:00 on the day {@code daysAhead} from today. */
    static Slot of(int daysAhead, int hour, int hours) {
      OffsetDateTime start =
          OffsetDateTime.now(ZoneOffset.ofHours(2))
              .plusDays(daysAhead)
              .withHour(hour)
              .truncatedTo(ChronoUnit.HOURS);
      DateTimeFormatter iso = DateTimeFormatter.ISO_OFFSET_DATE_TIME;
      return new Slot(start.format(iso), start.plusHours(hours).format(iso));
    }
  }

  /** Polls GET /api/bookings/{id} until it has the expected status; returns the last status. */
  static String waitForStatus(String bookingId, String expected, double timeoutSec) {
    double deadline = now() + timeoutSec;
    String status = "?";
    while (now() < deadline) {
      status = Gateway.getBooking(bookingId).text("status");
      if (status.equals(expected)) {
        break;
      }
      sleep(0.2);
    }
    return status;
  }

  static void title(String text) {
    System.out.println("\n=== " + text + " ===");
  }

  /** Prints a gateway call like "$ POST /api/bookings body=..." and its status and replica. */
  static void printCall(Resp r) {
    String path = r.url().replace(GATEWAY, "");
    String body = r.sentBody() != null ? "  body=" + Json.write(r.sentBody()) : "";
    System.out.println("$ " + r.method() + " " + path + body);
    System.out.println("  -> HTTP " + r.status() + ", X-Instance: " + r.instance());
  }

  /** Start point for {@code docker compose logs --since}: one second ago, to be safe. */
  static String logsSince() {
    return Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.SECONDS).toString();
  }

  /** "HH:mm:ss.SSS" part of a log line that starts with "yyyy-MM-dd HH:mm:ss.SSS". */
  static String timeOf(String logLine) {
    return logLine.length() >= 23 ? logLine.substring(11, 23) : logLine;
  }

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

  /** Runs {@code body} every {@code period} s in a new thread until t0 + seconds. */
  static Thread repeat(double t0, double seconds, double period, Runnable body) {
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

  static void joinAll(Thread... threads) {
    for (Thread thread : threads) {
      try {
        thread.join();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  static String[] prepend(String first, List<String> rest) {
    List<String> all = new ArrayList<>(List.of(first));
    all.addAll(rest);
    return all.toArray(new String[0]);
  }

  static String bar(int n) {
    return "#".repeat(n);
  }

  static String indent(String multiline) {
    return multiline.trim().replace("\n", "\n  ");
  }

  static String str(Object o) {
    return o == null ? "None" : o.toString();
  }

  // ==============================================================================================
  // 4. PLUMBING: HTTP client and a minimal JSON parser/writer (the JDK has none)
  // ==============================================================================================

  /**
   * One HTTP exchange: what was sent and what came back (body already parsed from JSON). If the
   * call failed (connection refused, timeout) the status is 0 and the body holds "error".
   */
  record Resp(
      String method,
      String url,
      Object sentBody,
      int status,
      Map<String, String> headers,
      Object body) {

    /** Replica that answered: every service sets the X-Instance header (e.g. catalog-service-2). */
    String instance() {
      return headers.getOrDefault("x-instance", "-");
    }

    /** Value at a dotted path in the JSON body, e.g. "booking.id" or "items.0.status"; or null. */
    Object get(String path) {
      return Json.at(body, path);
    }

    /** {@link #get} as text. */
    String text(String path) {
      return str(get(path));
    }

    /** JSON array at a dotted path ("" for the body itself) as a list of objects. */
    List<Map<String, Object>> list(String path) {
      return Json.objects(path.isEmpty() ? body : get(path));
    }
  }

  static final class Http {

    static final HttpClient CLIENT =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    static Resp get(String url) {
      return send("GET", url, null, null, 10);
    }

    static Resp get(String url, double timeoutSec) {
      return send("GET", url, null, null, timeoutSec);
    }

    static Resp post(String url, Object body) {
      return send("POST", url, body, null, 10);
    }

    static Resp post(String url, Object body, double timeoutSec) {
      return send("POST", url, body, null, timeoutSec);
    }

    static Resp patch(String url, Object body) {
      return send("PATCH", url, body, null, 10);
    }

    /** GET with HTTP basic auth (RabbitMQ management API). */
    static Resp getWithLogin(String url, double timeoutSec) {
      String auth =
          Base64.getEncoder().encodeToString(RABBIT_LOGIN.getBytes(StandardCharsets.UTF_8));
      return send("GET", url, null, auth, timeoutSec);
    }

    static Resp send(String method, String url, Object body, String basicAuth, double timeoutSec) {
      HttpRequest.Builder request =
          HttpRequest.newBuilder(URI.create(url))
              .timeout(Duration.ofMillis((long) (timeoutSec * 1000)));
      if (body != null) {
        request.header("Content-Type", "application/json");
        request.method(method, HttpRequest.BodyPublishers.ofString(Json.write(body)));
      } else {
        request.method(method, HttpRequest.BodyPublishers.noBody());
      }
      if (basicAuth != null) {
        request.header("Authorization", "Basic " + basicAuth);
      }
      try {
        HttpResponse<String> response =
            CLIENT.send(request.build(), HttpResponse.BodyHandlers.ofString());
        Map<String, String> headers = new TreeMap<>();
        response.headers().map().forEach((k, v) -> headers.put(k.toLowerCase(), v.get(0)));
        Object parsed;
        try {
          parsed = response.body().isEmpty() ? new LinkedHashMap<>() : Json.parse(response.body());
        } catch (RuntimeException notJson) {
          parsed = new LinkedHashMap<>(Map.of("raw", response.body()));
        }
        return new Resp(method, url, body, response.statusCode(), headers, parsed);
      } catch (IOException | InterruptedException e) {
        Map<String, Object> error = new LinkedHashMap<>(Map.of("error", String.valueOf(e)));
        return new Resp(method, url, body, 0, Map.of(), error);
      }
    }
  }

  /** Minimal JSON: objects become LinkedHashMap, arrays ArrayList, numbers BigDecimal. */
  static final class Json {

    /** Builds a JSON object from key/value pairs, keeping their order. */
    static Map<String, Object> object(Object... keysAndValues) {
      Map<String, Object> m = new LinkedHashMap<>();
      for (int i = 0; i < keysAndValues.length; i += 2) {
        m.put((String) keysAndValues[i], keysAndValues[i + 1]);
      }
      return m;
    }

    /** Value at a dotted path ("booking.id", "items.0.status"); null if any step is missing. */
    static Object at(Object root, String path) {
      Object node = root;
      for (String key : path.split("\\.")) {
        if (node instanceof Map<?, ?> m) {
          node = m.get(key);
        } else if (node instanceof List<?> l && key.matches("\\d+")) {
          int index = Integer.parseInt(key);
          node = index < l.size() ? l.get(index) : null;
        } else {
          return null;
        }
      }
      return node;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> map(Object o) {
      return o instanceof Map<?, ?> ? (Map<String, Object>) o : new LinkedHashMap<>();
    }

    @SuppressWarnings("unchecked")
    static List<Object> list(Object o) {
      return o instanceof List<?> ? (List<Object>) o : new ArrayList<>();
    }

    /** A JSON array of objects as a list of maps (non-objects become empty maps). */
    static List<Map<String, Object>> objects(Object o) {
      return list(o).stream().map(Json::map).toList();
    }

    private final String s;
    private int i;

    private Json(String s) {
      this.s = s;
    }

    static Object parse(String text) {
      Json p = new Json(text);
      p.ws();
      Object v = p.value();
      p.ws();
      if (p.i != text.length()) {
        throw new IllegalArgumentException("trailing data at " + p.i);
      }
      return v;
    }

    private void ws() {
      while (i < s.length() && Character.isWhitespace(s.charAt(i))) {
        i++;
      }
    }

    private Object value() {
      char c = s.charAt(i);
      if (c == '{') {
        Map<String, Object> m = new LinkedHashMap<>();
        i++;
        ws();
        if (s.charAt(i) == '}') {
          i++;
          return m;
        }
        while (true) {
          ws();
          String k = string();
          ws();
          i++; // ':'
          ws();
          m.put(k, value());
          ws();
          if (s.charAt(i++) == '}') {
            return m;
          }
        }
      }
      if (c == '[') {
        List<Object> l = new ArrayList<>();
        i++;
        ws();
        if (s.charAt(i) == ']') {
          i++;
          return l;
        }
        while (true) {
          ws();
          l.add(value());
          ws();
          if (s.charAt(i++) == ']') {
            return l;
          }
        }
      }
      if (c == '"') {
        return string();
      }
      if (s.startsWith("true", i)) {
        i += 4;
        return Boolean.TRUE;
      }
      if (s.startsWith("false", i)) {
        i += 5;
        return Boolean.FALSE;
      }
      if (s.startsWith("null", i)) {
        i += 4;
        return null;
      }
      int start = i;
      while (i < s.length() && "+-0123456789.eE".indexOf(s.charAt(i)) >= 0) {
        i++;
      }
      if (start == i) {
        throw new IllegalArgumentException("unexpected '" + c + "' at " + i);
      }
      return new BigDecimal(s.substring(start, i));
    }

    private String string() {
      StringBuilder sb = new StringBuilder();
      i++; // opening quote
      while (true) {
        char c = s.charAt(i++);
        if (c == '"') {
          return sb.toString();
        }
        if (c == '\\') {
          char e = s.charAt(i++);
          switch (e) {
            case 'n' -> sb.append('\n');
            case 't' -> sb.append('\t');
            case 'r' -> sb.append('\r');
            case 'b' -> sb.append('\b');
            case 'f' -> sb.append('\f');
            case 'u' -> {
              sb.append((char) Integer.parseInt(s.substring(i, i + 4), 16));
              i += 4;
            }
            default -> sb.append(e);
          }
        } else {
          sb.append(c);
        }
      }
    }

    static String write(Object o) {
      if (o == null) {
        return "null";
      }
      if (o instanceof String str) {
        StringBuilder sb = new StringBuilder("\"");
        for (char c : str.toCharArray()) {
          switch (c) {
            case '"' -> sb.append("\\\"");
            case '\\' -> sb.append("\\\\");
            case '\n' -> sb.append("\\n");
            default -> sb.append(c);
          }
        }
        return sb.append('"').toString();
      }
      if (o instanceof Map<?, ?> m) {
        List<String> parts = new ArrayList<>();
        m.forEach((k, v) -> parts.add(write(k.toString()) + ": " + write(v)));
        return "{" + String.join(", ", parts) + "}";
      }
      if (o instanceof List<?> l) {
        List<String> parts = new ArrayList<>();
        l.forEach(v -> parts.add(write(v)));
        return "[" + String.join(", ", parts) + "]";
      }
      return o.toString();
    }
  }
}
