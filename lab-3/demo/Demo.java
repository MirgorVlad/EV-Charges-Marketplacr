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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Demo client for the EV-charging marketplace, lab 3 (single file, JDK only).
 *
 * <p>Run from the lab folder: {@code java demo/Demo.java <command> [arg]}.
 *
 * <p>The client runs on the host, so it can reach only the ports published in docker-compose.yml:
 *
 * <pre>
 *   API gateway (Traefik)     http://localhost:8080/api/...   -> the four microservices
 *   Consul HTTP API           http://localhost:8500/v1/...    -> service registry, health checks
 *   Traefik API               http://localhost:8090/api/...   -> routers and server pools
 *   RabbitMQ management API   http://localhost:15672/api/...  -> exchanges, queues, DLQs (ev/ev)
 *   docker / docker compose   command line                    -> logs, scale, kill, pause, psql
 * </pre>
 *
 * <p>Commands:
 *
 * <pre>
 *   lab 2  status           Consul registry + Traefik routes (discovery, gateway)
 *          trace [msg]      synchronous chain gateway -> booking -> billing -> catalog
 *          saga             entity created/changed -> events -> consumers; booking saga
 *          balance [n]      server-side (Traefik) and client-side (LoadBalancer) balancing
 *          consumers [n]    competing consumers on one RabbitMQ queue
 *          failover         kill a catalog replica, watch Consul and both call paths
 *          breaker          pause billing, watch the circuit breaker in booking-service
 *          queues           RabbitMQ exchanges, bindings, queues and DLQs
 *   lab 3  outbox           broker down -> event waits in the outbox; duplicate dropped by inbox
 *          dlq              billing write fails -> 3 attempts -> DLQ -> booking compensates
 *          timeout [s]      billing blocked -> saga timeout (30 s) compensates
 *          consistency [n]  n sagas in parallel, booking DB vs billing DB
 *          tables           outbox / inbox / saga_log / payments summary
 * </pre>
 *
 * <p>Layout of this file: (1) one method per external API call, grouped by who is called;
 * (2) lab 2 commands; (3) lab 3 commands; (4) printing helpers; (5) HTTP and JSON plumbing.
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
              + "|outbox|dlq|timeout|consistency|tables [arg]");
      System.exit(2);
    }
    String arg = args.length > 1 ? args[1] : null;
    switch (args[0]) {
      // lab 2: microservices, discovery, gateway, balancing, messaging
      case "status" -> status();
      case "trace" -> trace(arg == null ? "hello" : arg);
      case "saga" -> saga();
      case "balance" -> balance(intArg(arg, 30));
      case "consumers" -> consumers(intArg(arg, 30));
      case "failover" -> failover(12.0);
      case "breaker" -> breaker();
      case "queues" -> queues();
      // lab 3: transactional outbox, DLQ, saga compensation
      case "outbox" -> outbox();
      case "dlq" -> dlq();
      case "timeout" -> timeout(intArg(arg, 45));
      case "consistency" -> consistency(intArg(arg, 30));
      case "tables" -> tables();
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

    /** GET /api/bookings/{id}/saga: reservation + its saga_log steps + its outbox rows. */
    static Resp getBookingSaga(String bookingId) {
      return Http.get(GATEWAY + "/api/bookings/" + bookingId + "/saga");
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

    /** GET /api/queues/%2F/{name}: one queue. */
    static Resp queue(String name) {
      return Http.getWithLogin(RABBIT + "/api/queues/%2F/" + name, 10);
    }

    /** GET /api/overview answers 200 once the broker is up again. */
    static boolean isUp() {
      return Http.getWithLogin(RABBIT + "/api/overview", 3).status() == 200;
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

    /**
     * Runs SQL in a service database: {@code docker compose exec postgres psql -d <db> -c <sql>}
     * (as the postgres superuser, for inspection only; the services use their own roles).
     */
    static String psql(String db, String sql) {
      return compose(
          "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-P", "pager=off", "-c",
          sql);
    }

    /** Same as {@link #psql}, but returns at once; the SQL keeps running in the background. */
    static Process psqlInBackground(String db, String sql) {
      try {
        return new ProcessBuilder(
                "docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db,
                "-c", sql)
            .directory(LAB_DIR.toFile())
            .redirectErrorStream(true)
            .start();
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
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
   * RabbitMQ topology: topic exchange ev.events and its bindings, the dead-letter exchange ev.dlx,
   * and every queue with its consumers, counters and arguments (x-dead-letter-exchange).
   */
  static void queues() {
    for (String exchange : List.of("ev.events", "ev.dlx")) {
      title("Bindings of exchange " + exchange);
      for (Map<String, Object> binding : RabbitMq.bindings(exchange)) {
        System.out.println(
            "  " + exchange + " --[" + binding.get("routing_key") + "]--> "
                + binding.get("destination"));
      }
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
  // 3. LAB 3 COMMANDS: transactional outbox, inbox, DLQ, saga compensation
  // ==============================================================================================

  /**
   * Transactional outbox: with RabbitMQ stopped, POST /api/bookings still commits (reservation +
   * outbox row in one transaction); the relay publishes the row once the broker is back. Then a
   * duplicate delivery is forced and the consumer's inbox (processed_messages) drops it.
   */
  static void outbox() {
    String since = logsSince();
    title("1. Outbox and inbox tables (booking DB)");
    showSql("booking", "\\d outbox");
    showSql("booking", "\\d processed_messages");

    title("2. Broker outage: docker compose stop rabbitmq");
    System.out.println("  " + clock() + "  " + indent(Docker.compose("stop", "rabbitmq")));

    title("3. Booking while RabbitMQ is down: the local transaction still commits");
    double t0 = now();
    Resp booked = bookAndPrint("ch-001", "drv-taras", Slot.of(20 + RANDOM.nextInt(300), 9, 2));
    String bookingId = booked.text("booking.id");
    String eventId = booked.text("event_id");
    sleep(2);
    showSql(
        "booking",
        "SELECT event_type, to_char(occurred_at, 'HH24:MI:SS.MS') AS occurred,"
            + " to_char(published_at, 'HH24:MI:SS.MS') AS published FROM outbox"
            + " WHERE payload->>'booking_id' = '" + bookingId + "'");
    System.out.println("  booking status now: " + Gateway.getBooking(bookingId).text("status"));

    title("4. docker compose start rabbitmq: the relay publishes the stored event");
    System.out.println("  " + clock() + "  " + indent(Docker.compose("start", "rabbitmq")));
    double deadline = now() + 60;
    while (now() < deadline && !RabbitMq.isUp()) {
      sleep(0.5);
    }
    System.out.printf(
        "  RabbitMQ API answers again after %.1f s since the booking%n", now() - t0);
    waitUntilSettled(bookingId, t0, 40);
    showLogs("booking-service", since, List.of("outbox relay"), 4);
    showSaga(bookingId);

    title("5. At-least-once delivery: the same message arrives twice, the inbox drops it");
    System.out.println("  Simulate a relay crash after publishing but before marking the row:");
    showSql("booking", "UPDATE outbox SET published_at = NULL WHERE id = '" + eventId + "'");
    sleep(3); // the relay (every 300 ms) publishes the row again
    showSql(
        "booking",
        "SELECT event_type, to_char(published_at, 'HH24:MI:SS.MS') AS published FROM outbox"
            + " WHERE id = '" + eventId + "'");
    showLogs("billing-service", since, List.of(eventId, bookingId), 6);
    showSql(
        "billing",
        "SELECT message_id, message_type, to_char(processed_at, 'HH24:MI:SS.MS') AS processed"
            + " FROM processed_messages WHERE message_id = '" + eventId + "'");
    showPayments(bookingId);
    System.out.println("  booking status: " + Gateway.getBooking(bookingId).text("status"));
  }

  /**
   * Saga compensation triggered by the DLQ. Drivers whose id starts with "fault-" make a trigger
   * in the billing DB throw on INSERT INTO payments; billing's consumer tries 3 times, then the
   * message is dead-lettered to billing.booking-events.dlq. booking-service (the producer) listens
   * to that DLQ and runs the compensating transaction Pending -> Cancelled.
   */
  static void dlq() {
    String since = logsSince();
    Resp dlqBefore = RabbitMq.queue("billing.booking-events.dlq");

    title("1. Booking for driver 'fault-drv-nazar': billing's INSERT INTO payments will throw");
    double t0 = now();
    Resp booked =
        bookAndPrint("ch-003", "fault-drv-nazar", Slot.of(20 + RANDOM.nextInt(300), 14, 3));
    String bookingId = booked.text("booking.id");
    String eventId = booked.text("event_id");
    waitUntilSettled(bookingId, t0, 40);
    sleep(1.5);

    title("2. billing-service (consumer): 3 attempts, each rolled back, then DEAD-LETTER");
    showLogs("billing-service", since, List.of(eventId, bookingId), 10);

    title("3. booking-service (producer): DLQ consumer runs the compensating transaction");
    showLogs("booking-service", since, List.of(eventId, bookingId), 10);

    title("4. Saga log and outbox of the reservation");
    showSaga(bookingId);

    title("5. Billing after the saga: no hold, no payment event, compensation recorded");
    showPayments(bookingId);
    showSql(
        "billing",
        "SELECT event_type, to_char(occurred_at, 'HH24:MI:SS.MS') AS occurred FROM outbox"
            + " WHERE payload->>'booking_id' = '" + bookingId + "'");
    showSql(
        "billing",
        "SELECT message_type, to_char(processed_at, 'HH24:MI:SS.MS') AS processed"
            + " FROM processed_messages WHERE message_id = '" + eventId + "'");
    System.out.println(
        "  (no row for booking.created: the failed attempts rolled back their inbox record too)");

    title("6. Dead-letter queue billing.booking-events.dlq (management API, stats every 5 s)");
    Object deliveredBefore = dlqBefore.get("message_stats.deliver_get");
    deliveredBefore = deliveredBefore == null ? 0 : deliveredBefore;
    Resp dlqAfter = RabbitMq.queue("billing.booking-events.dlq");
    for (int i = 0; i < 20 && deliveredBefore.equals(deliveredOf(dlqAfter)); i++) {
      sleep(0.5); // the management API refreshes its counters only every few seconds
      dlqAfter = RabbitMq.queue("billing.booking-events.dlq");
    }
    System.out.printf(
        "  messages delivered from the DLQ: %s -> %s, ready now: %s, consumers: %s%n",
        deliveredBefore,
        deliveredOf(dlqAfter),
        dlqAfter.get("messages_ready"),
        dlqAfter.get("consumers"));

    title("7. notification-service saw the whole story");
    showLogs("notification-service", since, List.of(bookingId), 10);
  }

  static Object deliveredOf(Resp queue) {
    Object delivered = queue.get("message_stats.deliver_get");
    return delivered == null ? 0 : delivered;
  }

  /**
   * Saga compensation triggered by the timeout. A separate session holds an EXCLUSIVE lock on
   * billing.payments; billing's writes give up after lock_timeout (12 s) and are retried. After
   * 30 s in Pending, booking-service's timeout scanner compensates. With a 45 s lock all three
   * attempts fail and the message reaches the DLQ late (compensation skipped: already Cancelled);
   * with a 35 s lock the third attempt succeeds after the timeout and the late hold is voided.
   */
  static void timeout(int lockSeconds) {
    String since = logsSince();
    title(
        "1. Hold an EXCLUSIVE lock on billing.payments for " + lockSeconds
            + " s (a long maintenance job)");
    String lockSql =
        "BEGIN; LOCK TABLE payments IN EXCLUSIVE MODE; SELECT pg_sleep(" + lockSeconds
            + "); COMMIT;";
    System.out.println("$ psql -d billing -c \"" + lockSql + "\" &   (started " + clock() + ")");
    Process lock = Docker.psqlInBackground("billing", lockSql);
    sleep(1.5);

    title("2. Booking for a normal driver: billing's write waits for the lock (lock_timeout 12 s)");
    double t0 = now();
    Resp booked = bookAndPrint("ch-001", "drv-oksana", Slot.of(20 + RANDOM.nextInt(300), 20, 2));
    String bookingId = booked.text("booking.id");
    String eventId = booked.text("event_id");
    waitUntilSettled(bookingId, t0, 60);

    title("3. Waiting until the lock is released and billing has settled (payment Voided)");
    double deadline = now() + 45;
    while (now() < deadline
        && !"Voided".equals(Gateway.payments(bookingId).get("items.0.status"))) {
      sleep(0.5);
    }
    try {
      lock.waitFor();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    System.out.printf("  done %.1f s after the booking (%s)%n", now() - t0, clock());
    sleep(1);

    title("4. billing-service (consumer): lock timeouts and retries, then the cancel");
    showLogs("billing-service", since, List.of(eventId, bookingId), 12);

    title("5. booking-service (producer): saga timeout compensates; late messages change nothing");
    showLogs("booking-service", since, List.of(eventId, bookingId), 10);

    title("6. Saga log and outbox of the reservation");
    showSaga(bookingId);

    title("7. Billing after the saga");
    showPayments(bookingId);
    showSql(
        "billing",
        "SELECT event_type FROM outbox WHERE payload->>'booking_id' = '" + bookingId + "'");
  }

  /**
   * Many sagas at once on scaled services, then the cross-service invariant is checked through the
   * APIs of both services: Confirmed <-> Authorized, Rejected <-> Declined, Cancelled <-> Voided.
   */
  static void consistency(int n) {
    title(n + " bookings in parallel: normal / over the 1500 UAH limit / fault- driver");
    int baseDay = 400 + RANDOM.nextInt(3000);
    String[] kinds = {"normal", "normal", "normal", "over-limit", "fault"};
    String[] kindOfCall = new String[n];
    List<Future<Resp>> calls = new ArrayList<>();
    ExecutorService pool = Executors.newFixedThreadPool(6); // at most 6 requests at a time
    double t0 = now();
    for (int i = 0; i < n; i++) {
      String kind = kinds[i % kinds.length];
      String chargerId = kind.equals("over-limit") ? "ch-002" : "ch-001"; // ch-002 8 h > 1500 UAH
      String driverId = kind.equals("fault") ? "fault-drv-" + i : "drv-" + i; // fault -> DLQ
      Slot slot = Slot.of(baseDay + i, 8, kind.equals("over-limit") ? 8 : 2);
      kindOfCall[i] = kind;
      calls.add(pool.submit(() -> Gateway.createBooking(chargerId, driverId, slot)));
    }
    Map<String, String> kindByBooking = new LinkedHashMap<>();
    Map<String, Integer> acceptedBy = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      Resp r = await(calls.get(i));
      if (r.status() == 201) {
        kindByBooking.put(r.text("booking.id"), kindOfCall[i]);
        acceptedBy.merge(r.instance(), 1, Integer::sum);
      } else {
        System.out.println("  POST failed: HTTP " + r.status() + " " + r.body());
      }
    }
    pool.shutdown();
    System.out.printf(
        "  created %d bookings in %.2f s; accepted by %s%n",
        kindByBooking.size(), now() - t0, acceptedBy);

    title("Driver cancels two confirmed bookings");
    double deadline = now() + 20;
    List<String> cancelled = new ArrayList<>();
    for (Map.Entry<String, String> booking : kindByBooking.entrySet()) {
      if (cancelled.size() == 2 || now() > deadline) {
        break;
      }
      if (booking.getValue().equals("normal")) {
        waitForStatus(booking.getKey(), "Confirmed", 10);
        Resp r = Gateway.cancelBooking(booking.getKey());
        System.out.println("  cancel " + booking.getKey() + " -> HTTP " + r.status());
        cancelled.add(booking.getKey());
      }
    }

    title("Final state of every saga (booking DB vs billing DB)");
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
        Object paymentStatus = Gateway.payments(id).get("items.0.status");
        String payment = paymentStatus == null ? "none" : paymentStatus.toString();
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
    summary.forEach((k, v) -> System.out.printf("  %-56s %3d%n", k, v));
    System.out.printf(
        "  invariant Confirmed<->Authorized, Rejected<->Declined, Cancelled<->Voided: %d of %d"
            + " sagas consistent, %d violation(s) (%.1f s after start)%n",
        kindByBooking.size() - violations.size(),
        kindByBooking.size(),
        violations.size(),
        now() - t0);
    violations.forEach(v -> System.out.println("  VIOLATION " + v));
  }

  /** Summary of the outbox / inbox / saga tables in both databases (SQL through psql). */
  static void tables() {
    title("booking DB");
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
    title("billing DB");
    showSql("billing", "SELECT status, count(*) FROM payments GROUP BY 1 ORDER BY 1");
    showSql(
        "billing",
        "SELECT event_type, count(*) AS rows, count(published_at) AS published FROM outbox"
            + " GROUP BY 1 ORDER BY 1");
    showSql(
        "billing", "SELECT message_type, count(*) FROM processed_messages GROUP BY 1 ORDER BY 1");
  }

  // ---------- lab 3 helpers

  /** POST /api/bookings and print the new reservation (or the error). */
  static Resp bookAndPrint(String chargerId, String driverId, Slot slot) {
    Resp r = Gateway.createBooking(chargerId, driverId, slot);
    printCall(r);
    if (r.status() == 201) {
      System.out.println(
          "  booking " + r.text("booking.id") + " status=" + r.text("booking.status")
              + " amount=" + r.text("booking.quote_total")
              + " event_id(booking.created)=" + r.text("event_id") + "  at " + clock());
    } else {
      System.out.println("  " + r.body());
    }
    return r;
  }

  /** Polls GET /api/bookings/{id} until the saga leaves Pending; prints when and how. */
  static void waitUntilSettled(String bookingId, double t0, double timeoutSec) {
    double deadline = now() + timeoutSec;
    while (now() < deadline && "Pending".equals(Gateway.getBooking(bookingId).text("status"))) {
      sleep(0.25);
    }
    Resp booking = Gateway.getBooking(bookingId);
    Object reason = booking.get("cancel_reason");
    System.out.printf(
        "  booking %s: Pending -> %s after %.2f s (%s)%s%n",
        bookingId,
        booking.text("status"),
        now() - t0,
        clock(),
        reason != null ? "\n    cancel_reason: " + reason : "");
  }

  /** GET /api/bookings/{id}/saga: prints the saga_log steps and when each outbox row was sent. */
  static void showSaga(String bookingId) {
    Resp view = Gateway.getBookingSaga(bookingId);
    System.out.println("$ GET /api/bookings/" + bookingId + "/saga");
    Object reason = view.get("cancel_reason");
    System.out.println(
        "  status=" + view.text("status") + (reason != null ? "  cancel_reason=" + reason : ""));
    System.out.println("  saga_log:");
    OffsetDateTime first = null;
    for (Map<String, Object> step : view.list("saga_log")) {
      OffsetDateTime at = OffsetDateTime.parse(str(step.get("at")));
      first = first == null ? at : first;
      System.out.printf(
          "    %s  +%6.2f s  %-34s %s%n",
          at.format(HMS),
          Duration.between(first, at).toMillis() / 1000.0,
          step.get("step"),
          str(step.get("detail")));
    }
    System.out.println("  outbox (booking-service):");
    for (Map<String, Object> event : view.list("outbox")) {
      Object published = event.get("published_at");
      String delay =
          published == null
              ? "NOT PUBLISHED"
              : String.format(
                  "published after %.2f s",
                  Duration.between(
                              OffsetDateTime.parse(str(event.get("occurred_at"))),
                              OffsetDateTime.parse(str(published)))
                          .toMillis()
                      / 1000.0);
      System.out.printf(
          "    %-18s id=%s occurred %s  published %s  (%s)%n",
          event.get("event_type"), event.get("id"), hms(event.get("occurred_at")),
          hms(published), delay);
    }
  }

  /** GET /api/payments?booking_id=...: prints the billing side of one saga. */
  static void showPayments(String bookingId) {
    System.out.println("$ GET /api/payments?booking_id=" + bookingId);
    List<Map<String, Object>> payments = Gateway.payments(bookingId).list("items");
    if (payments.isEmpty()) {
      System.out.println("  (no payment rows)");
    }
    for (Map<String, Object> p : payments) {
      System.out.println(
          "  payment " + p.get("status") + " " + p.get("amount") + " " + p.get("currency")
              + (p.get("reason") != null ? "  reason=" + p.get("reason") : ""));
    }
  }

  /** Runs SQL with psql in the given service database and prints command and result. */
  static void showSql(String db, String sql) {
    System.out.println("$ psql -d " + db + " -c \"" + sql + "\"");
    for (String line : Docker.psql(db, sql).split("\n")) {
      System.out.println("  " + line);
    }
  }

  /** Prints up to {@code max} log lines of a service (since a moment) mentioning any of ids. */
  static void showLogs(String service, String since, List<String> ids, int max) {
    System.out.println("$ docker compose logs " + service + " | grep <ids>");
    int shown = 0;
    for (String line : Docker.logs(service, since)) {
      if (ids.stream().anyMatch(line::contains)) {
        String text = line.length() > 11 ? line.substring(11) : line; // drop the date
        System.out.println("  " + text.replaceAll("\\s+", " "));
        if (++shown >= max) {
          break;
        }
      }
    }
    if (shown == 0) {
      System.out.println("  (no lines)");
    }
  }

  // ==============================================================================================
  // 4. SHARED HELPERS: slots, waiting, printing, time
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

  static final DateTimeFormatter HMS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

  static String clock() {
    return OffsetDateTime.now(ZoneOffset.UTC).format(HMS) + " UTC";
  }

  static String hms(Object isoTime) {
    return isoTime == null ? "-" : OffsetDateTime.parse(isoTime.toString()).format(HMS);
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

  static <T> T await(Future<T> future) {
    try {
      return future.get();
    } catch (InterruptedException | ExecutionException e) {
      throw new IllegalStateException(e);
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
  // 5. PLUMBING: HTTP client and a minimal JSON parser/writer (the JDK has none)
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
