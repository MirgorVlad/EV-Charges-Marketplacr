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
 * Demo / test client for the EV-charging microservices (JDK only, runs on the host).
 *
 * <p>Usage (from the lab folder): {@code java demo/Demo.java <command> [args]} <br>
 * Commands: status, trace [msg], saga, balance [n], consumers [n], failover, breaker, queues,
 * outbox, dlq, timeout [s], consistency [n], tables
 */
public class Demo {

  static final String GATEWAY = "http://localhost:8080";
  static final String CONSUL = "http://localhost:8500";
  static final String TRAEFIK = "http://localhost:8090";
  static final String RABBIT = "http://localhost:15672";
  static final List<String> SERVICES =
      List.of("catalog-service", "booking-service", "billing-service", "notification-service");
  static final Path CODE_DIR =
      Files.exists(Path.of("docker-compose.yml"))
          ? Path.of("").toAbsolutePath()
          : Path.of("..").toAbsolutePath().normalize();
  static final HttpClient HTTP =
      HttpClient.newBuilder()
          .version(HttpClient.Version.HTTP_1_1)
          .connectTimeout(Duration.ofSeconds(5))
          .build();
  static final Random RND = new Random();

  public static void main(String[] args) throws Exception {
    if (args.length == 0) {
      System.err.println(
          "usage: java demo/Demo.java status|trace|saga|balance|consumers|failover|breaker|queues"
              + "|outbox|dlq|timeout|consistency|tables [arg]");
      System.exit(2);
    }
    String arg = args.length > 1 ? args[1] : null;
    switch (args[0]) {
      case "status" -> status();
      case "trace" -> trace(arg == null ? "hello" : arg);
      case "saga" -> saga();
      case "balance" -> balance(arg == null ? 30 : Integer.parseInt(arg));
      case "consumers" -> consumers(arg == null ? 30 : Integer.parseInt(arg));
      case "failover" -> failover(12.0);
      case "breaker" -> breaker();
      case "queues" -> queues();
      case "outbox" -> outbox();
      case "dlq" -> dlq();
      case "timeout" -> timeout(arg == null ? 45 : Integer.parseInt(arg));
      case "consistency" -> consistency(arg == null ? 30 : Integer.parseInt(arg));
      case "tables" -> tables();
      default -> {
        System.err.println("unknown command " + args[0]);
        System.exit(2);
      }
    }
  }

  // ------------------------------------------------------------------ HTTP and shell helpers

  record Resp(int status, Map<String, String> headers, Object body) {
    Map<String, Object> map() {
      return body instanceof Map<?, ?> ? asMap(body) : new LinkedHashMap<>();
    }

    String header(String name) {
      return headers.getOrDefault(name.toLowerCase(), "-");
    }
  }

  static Resp http(String method, String url, Object body, String auth, double timeoutSec) {
    HttpRequest.Builder b =
        HttpRequest.newBuilder(URI.create(url))
            .timeout(Duration.ofMillis((long) (timeoutSec * 1000)));
    if (body != null) {
      b.header("Content-Type", "application/json");
      b.method(method, HttpRequest.BodyPublishers.ofString(Json.write(body)));
    } else {
      b.method(method, HttpRequest.BodyPublishers.noBody());
    }
    if (auth != null) {
      b.header("Authorization", "Basic " + auth);
    }
    try {
      HttpResponse<String> r = HTTP.send(b.build(), HttpResponse.BodyHandlers.ofString());
      Map<String, String> headers = new TreeMap<>();
      r.headers().map().forEach((k, v) -> headers.put(k.toLowerCase(), v.get(0)));
      Object parsed;
      try {
        parsed = r.body().isEmpty() ? new LinkedHashMap<>() : Json.parse(r.body());
      } catch (RuntimeException e) {
        parsed = new LinkedHashMap<>(Map.of("raw", r.body()));
      }
      return new Resp(r.statusCode(), headers, parsed);
    } catch (IOException | InterruptedException e) {
      return new Resp(0, Map.of(), new LinkedHashMap<>(Map.of("error", String.valueOf(e))));
    }
  }

  static Resp http(String method, String url) {
    return http(method, url, null, null, 10);
  }

  static String run(Path dir, String... cmd) {
    try {
      Process p = new ProcessBuilder(cmd).directory(dir.toFile()).redirectErrorStream(true).start();
      String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      p.waitFor();
      return out;
    } catch (IOException | InterruptedException e) {
      return String.valueOf(e);
    }
  }

  static String compose(String... args) {
    List<String> cmd = new ArrayList<>(List.of("docker", "compose"));
    cmd.addAll(Arrays.asList(args));
    return run(CODE_DIR, cmd.toArray(new String[0]));
  }

  static String docker(String... args) {
    List<String> cmd = new ArrayList<>(List.of("docker"));
    cmd.addAll(Arrays.asList(args));
    return String.join(" ", run(CODE_DIR, cmd.toArray(new String[0])).trim().split("\\s+"));
  }

  static void title(String text) {
    System.out.println("\n=== " + text + " ===");
  }

  static Resp show(String method, String path, Map<String, Object> body) {
    Resp r = http(method, GATEWAY + path, body, null, 10);
    System.out.println(
        "$ " + method + " " + path + (body != null ? "  body=" + Json.write(body) : ""));
    System.out.println("  -> HTTP " + r.status() + ", X-Instance: " + r.header("X-Instance"));
    return r;
  }

  static void sleep(double seconds) {
    try {
      Thread.sleep((long) (seconds * 1000));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  static double now() {
    return System.nanoTime() / 1e9;
  }

  static String bar(int n) {
    return "#".repeat(n);
  }

  @SuppressWarnings("unchecked")
  static Map<String, Object> asMap(Object o) {
    return o instanceof Map<?, ?> ? (Map<String, Object>) o : new LinkedHashMap<>();
  }

  @SuppressWarnings("unchecked")
  static List<Object> asList(Object o) {
    return o instanceof List<?> ? (List<Object>) o : new ArrayList<>();
  }

  static Map<String, Object> obj(Object... kv) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put((String) kv[i], kv[i + 1]);
    }
    return m;
  }

  static String str(Object o) {
    return o == null ? "None" : o.toString();
  }

  // ------------------------------------------------------------------ commands

  /** What Consul knows (discovery) and what Traefik routes to (gateway). */
  static void status() {
    title("docker compose ps");
    System.out.println(
        compose("ps", "--format", "table {{.Name}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}"));
    title("Consul registry: GET /v1/health/service/<name>");
    for (String svc : SERVICES) {
      List<Object> entries = asList(http("GET", CONSUL + "/v1/health/service/" + svc).body());
      System.out.println(svc + ": " + entries.size() + " instance(s)");
      for (Object e : entries) {
        Map<String, Object> s = asMap(asMap(e).get("Service"));
        List<String> checks = new ArrayList<>();
        for (Object c : asList(asMap(e).get("Checks"))) {
          if (!str(asMap(c).get("ServiceID")).isEmpty()) {
            checks.add(str(asMap(c).get("Status")));
          }
        }
        List<String> tags = new ArrayList<>();
        for (Object t : asList(s.get("Tags"))) {
          if (t.toString().contains("rule")) {
            tags.add("'" + t + "'");
          }
        }
        System.out.printf(
            "  - %-24s %s:%s  health=%s  tags=%s%n",
            asMap(s.get("Meta")).getOrDefault("instance", s.get("ID")),
            s.get("Address"),
            s.get("Port"),
            String.join(",", checks),
            tags);
      }
    }
    title("Traefik (api-gateway): GET /api/http/services");
    for (Object o : asList(http("GET", TRAEFIK + "/api/http/services").body())) {
      Map<String, Object> s = asMap(o);
      if (!"consulcatalog".equals(s.get("provider"))) {
        continue;
      }
      List<String> servers = new ArrayList<>();
      for (Object x : asList(asMap(s.get("loadBalancer")).get("servers"))) {
        servers.add("'" + asMap(x).get("url") + "'");
      }
      servers.sort(null);
      System.out.println(s.get("name") + ": " + servers);
    }
    for (Object o : asList(http("GET", TRAEFIK + "/api/http/routers").body())) {
      Map<String, Object> r = asMap(o);
      if ("consulcatalog".equals(r.get("provider"))) {
        System.out.println(
            "router " + r.get("name") + ": rule=" + r.get("rule") + " -> " + r.get("service"));
      }
    }
  }

  /** Synchronous chain: client -> gateway -> booking -> billing -> catalog. */
  static void trace(String msg) {
    title("GET " + GATEWAY + "/api/trace?msg=" + msg);
    Resp r = http("GET", GATEWAY + "/api/trace?msg=" + msg);
    System.out.println("HTTP " + r.status() + "; X-Instance: " + r.header("X-Instance"));
    System.out.println("message: " + r.map().get("message"));
    int i = 1;
    for (Object o : asList(r.map().get("hops"))) {
      Map<String, Object> hop = asMap(o);
      System.out.printf(
          "hop %d: %s [%s @ %s]%n",
          i++, hop.get("service"), hop.get("instance"), hop.get("address"));
      System.out.println("        received: " + hop.get("protocol") + " from " + hop.get("caller"));
      if (hop.containsKey("next")) {
        System.out.println("        next:     " + hop.get("next"));
      }
    }
  }

  static String[] slot(int dayOffset, int hour, int hours) {
    OffsetDateTime start =
        OffsetDateTime.now(ZoneOffset.ofHours(2))
            .plusDays(dayOffset)
            .withHour(hour)
            .truncatedTo(ChronoUnit.HOURS);
    DateTimeFormatter f = DateTimeFormatter.ISO_OFFSET_DATE_TIME;
    return new String[] {start.format(f), start.plusHours(hours).format(f)};
  }

  static String waitStatus(String bookingId, String expected, double timeout) {
    double deadline = now() + timeout;
    String status = "?";
    while (now() < deadline) {
      status =
          str(
              http("GET", GATEWAY + "/api/bookings/" + bookingId)
                  .map()
                  .getOrDefault("status", "?"));
      if (status.equals(expected)) {
        break;
      }
      sleep(0.2);
    }
    return status;
  }

  /** Asynchronous communication: entity created/changed -> event -> queue -> consumers. */
  static void saga() {
    String chargerId = "ch-demo-" + (Instant.now().getEpochSecond() % 100000);
    int day = 10 + RND.nextInt(290);

    title("1. Create an entity (Catalog): charger.registered goes to RabbitMQ");
    Resp r =
        show(
            "POST",
            "/api/chargers",
            obj(
                "id",
                chargerId,
                "host_id",
                "host-mykola",
                "title",
                "Приватний будинок, Ірпінь",
                "address",
                "Ірпінь, вул. Університетська, 5",
                "connector_type",
                "Type2",
                "power_kw",
                22,
                "tariff_per_kwh",
                10.0));
    System.out.println("  charger=" + r.map().get("id") + " event_id=" + r.map().get("event_id"));

    title("2. Modify the entity: charger.updated goes to RabbitMQ");
    r = show("PATCH", "/api/chargers/" + chargerId, obj("tariff_per_kwh", 11.5));
    System.out.println(
        "  tariff_per_kwh="
            + r.map().get("tariff_per_kwh")
            + " event_id="
            + r.map().get("event_id"));

    title("3. Booking: sync calls (catalog, billing->catalog), then booking.created -> saga");
    String[] s1 = slot(day, 18, 2);
    double t0 = now();
    r =
        show(
            "POST",
            "/api/bookings",
            obj(
                "charger_id",
                chargerId,
                "driver_id",
                "drv-taras",
                "start_at",
                s1[0],
                "end_at",
                s1[1]));
    Map<String, Object> b = r.map();
    Map<String, Object> q = asMap(b.get("quote"));
    Map<String, Object> booking = asMap(b.get("booking"));
    String bookingOk = str(booking.get("id"));
    System.out.println("  sync calls: " + b.get("sync_calls"));
    System.out.println(
        "  quote: "
            + q.get("estimated_kwh")
            + " kWh x "
            + q.get("tariff_per_kwh")
            + " + fee "
            + q.get("booking_fee")
            + " = "
            + q.get("total")
            + " "
            + q.get("currency"));
    System.out.println(
        "  booking " + bookingOk + ": status right after POST = " + booking.get("status"));
    String fin = waitStatus(bookingOk, "Confirmed", 10);
    System.out.printf(
        "  after payment.authorized -> status = %s (%.2f s after POST)%n", fin, now() - t0);

    title("4. Overlapping slot on the same charger is refused");
    r =
        show(
            "POST",
            "/api/bookings",
            obj(
                "charger_id",
                chargerId,
                "driver_id",
                "drv-oksana",
                "start_at",
                s1[0],
                "end_at",
                s1[1]));
    System.out.println("  detail: " + r.map().get("detail"));

    title("5. Expensive booking: billing declines the hold -> compensation (booking Rejected)");
    String[] s2 = slot(day, 8, 8);
    r =
        show(
            "POST",
            "/api/bookings",
            obj(
                "charger_id",
                "ch-002",
                "driver_id",
                "drv-oksana",
                "start_at",
                s2[0],
                "end_at",
                s2[1]));
    if (r.status() == 409) { // slot taken by an earlier run: move it
      s2 = slot(day + 1, 8, 8);
      r =
          show(
              "POST",
              "/api/bookings",
              obj(
                  "charger_id",
                  "ch-002",
                  "driver_id",
                  "drv-oksana",
                  "start_at",
                  s2[0],
                  "end_at",
                  s2[1]));
    }
    String bookingBad = str(asMap(r.map().get("booking")).get("id"));
    System.out.println(
        "  quote total = " + asMap(r.map().get("quote")).get("total") + " UAH (limit 1500)");
    System.out.println(
        "  booking " + bookingBad + ": final status = " + waitStatus(bookingBad, "Rejected", 10));

    title("6. Cancel the confirmed booking: booking.cancelled -> billing voids the hold");
    show("POST", "/api/bookings/" + bookingOk + "/cancel", null);
    sleep(1.5);
    for (String bid : List.of(bookingOk, bookingBad)) {
      for (Object o :
          asList(http("GET", GATEWAY + "/api/payments?booking_id=" + bid).map().get("items"))) {
        Map<String, Object> item = asMap(o);
        System.out.println(
            "  payment for "
                + bid
                + ": "
                + item.get("status")
                + " "
                + item.get("amount")
                + " "
                + item.get("currency")
                + (item.get("reason") != null ? " reason=" + item.get("reason") : ""));
      }
    }

    title("7. Event flow seen by notification-service (docker compose logs)");
    sleep(1.0);
    List<String> ids = List.of(chargerId, bookingOk, bookingBad);
    for (String line : compose("logs", "--no-log-prefix", "notification-service").split("\n")) {
      if (line.contains("NOTIFY ") && ids.stream().anyMatch(line::contains)) {
        System.out.println(
            "  " + line.substring(11, 23) + " " + line.substring(line.indexOf("NOTIFY ") + 7));
      }
    }
  }

  /** Server-side (Traefik) and client-side (Consul + round-robin) load balancing. */
  static void balance(int n) {
    title("Server-side LB: " + n + " x GET /api/chargers through Traefik");
    Map<String, Integer> counts = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      Resp r = http("GET", GATEWAY + "/api/chargers");
      counts.merge(r.header("X-Instance") + " (HTTP " + r.status() + ")", 1, Integer::sum);
    }
    counts.forEach((k, v) -> System.out.printf("  %-36s %3d  %s%n", k, v, bar(v)));

    title("Client-side LB: " + n + " x GET /api/trace (booking -> billing -> catalog)");
    Map<String, Map<String, Integer>> perService = new TreeMap<>();
    for (int i = 0; i < n; i++) {
      for (Object o : asList(http("GET", GATEWAY + "/api/trace?msg=lb").map().get("hops"))) {
        Map<String, Object> hop = asMap(o);
        perService
            .computeIfAbsent(str(hop.get("service")), k -> new TreeMap<>())
            .merge(str(hop.get("instance")), 1, Integer::sum);
      }
    }
    for (String svc : List.of("booking-service", "billing-service", "catalog-service")) {
      String who = svc.equals("booking-service") ? "Traefik" : "caller's client-side round-robin";
      System.out.println("  " + svc + " (chosen by " + who + "):");
      perService
          .getOrDefault(svc, Map.of())
          .forEach((inst, v) -> System.out.printf("    %-30s %3d  %s%n", inst, v, bar(v)));
    }
  }

  static Map<String, Integer> notifyCounts(String since) {
    Map<String, Integer> counts = new TreeMap<>();
    Pattern p = Pattern.compile("NOTIFY by=(\\S+) type=charger\\.updated");
    for (String line :
        compose("logs", "--no-log-prefix", "--since", since, "notification-service").split("\n")) {
      Matcher m = p.matcher(line);
      if (m.find()) {
        counts.merge(m.group(1), 1, Integer::sum);
      }
    }
    return counts;
  }

  /** Competing consumers: N events on one queue are shared by the notification replicas. */
  static void consumers(int n) {
    String since = Instant.now().truncatedTo(ChronoUnit.SECONDS).toString();
    sleep(1);
    title(n + " x PATCH /api/chargers/ch-003 -> " + n + " charger.updated events");
    for (int i = 0; i < n; i++) {
      http(
          "PATCH",
          GATEWAY + "/api/chargers/ch-003",
          obj("tariff_per_kwh", 8.0 + i / 100.0),
          null,
          10);
    }
    sleep(3);
    Map<String, Integer> counts = notifyCounts(since);
    title("Messages handled per notification-service replica (queue 'notifications')");
    counts.forEach((inst, v) -> System.out.printf("  %-30s %3d  %s%n", inst, v, bar(v)));
    System.out.println(
        "  total " + counts.values().stream().mapToInt(Integer::intValue).sum() + " of " + n);
  }

  static List<String> replicas(String service) {
    String out =
        docker(
            "ps",
            "--filter",
            "label=com.docker.compose.service=" + service,
            "--filter",
            "label=com.docker.compose.project=evcharge",
            "--format",
            "{{.Names}}");
    List<String> names = new ArrayList<>(Arrays.asList(out.split(" ")));
    names.removeIf(String::isBlank);
    names.sort(null);
    return names;
  }

  static List<String> consulInstances(String service) {
    List<String> names = new ArrayList<>();
    for (Object e :
        asList(http("GET", CONSUL + "/v1/health/service/" + service + "?passing=true").body())) {
      names.add(str(asMap(asMap(asMap(e).get("Service")).get("Meta")).get("instance")));
    }
    names.sort(null);
    return names;
  }

  /** Kill one catalog replica (crash, no deregistration) and watch traffic during recovery. */
  static void failover(double seconds) {
    List<String> all = replicas("catalog-service");
    String victim = all.get(all.size() - 1);
    String shortName = victim.replaceFirst("^evcharge-", "");
    title("Before");
    System.out.println(
        "  healthy catalog-service in Consul: " + consulInstances("catalog-service"));

    String since = Instant.now().truncatedTo(ChronoUnit.SECONDS).toString();
    title("docker kill " + victim + "  (SIGKILL: no graceful deregistration)");
    System.out.println("  " + docker("kill", victim));
    double t0 = now();
    AtomicReference<Double> removedAt = new AtomicReference<>();
    // Three independent pollers: Consul (4/s), the Traefik path and the client-side path.
    Thread consul =
        loop(
            t0,
            seconds,
            0.25,
            () -> {
              if (removedAt.get() == null
                  && !consulInstances("catalog-service").contains(shortName)) {
                removedAt.set(now() - t0);
              }
            });
    List<String[]> gwRows = new ArrayList<>();
    Thread gw =
        loop(
            t0,
            seconds,
            0.3,
            () -> {
              double t = now() - t0;
              Resp r = http("GET", GATEWAY + "/api/chargers", null, null, 5);
              gwRows.add(
                  new String[] {
                    fmt(t),
                    String.valueOf(r.status()),
                    fmt((now() - t0 - t) * 1000, "%5.0f"),
                    r.header("X-Instance")
                  });
            });
    List<String[]> trRows = new ArrayList<>();
    Thread tr =
        loop(
            t0,
            seconds,
            0.2,
            () -> {
              double t = now() - t0;
              Resp r = http("GET", GATEWAY + "/api/trace?msg=failover", null, null, 5);
              String cat = "-";
              for (Object o : asList(r.map().get("hops"))) {
                if ("catalog-service".equals(asMap(o).get("service"))) {
                  cat = str(asMap(o).get("instance"));
                }
              }
              trRows.add(
                  new String[] {
                    fmt(t), String.valueOf(r.status()), fmt((now() - t0 - t) * 1000, "%5.0f"), cat
                  });
            });
    join(consul, gw, tr);

    title("Traefik path: GET /api/chargers (server-side LB, no retry)");
    gwRows.forEach(r -> System.out.printf("  t=%ss  HTTP %3s %s ms  %s%n", (Object[]) r));
    title(
        "Client-side path: GET /api/trace (booking -> billing -> catalog, retry on the next"
            + " instance)");
    trRows.forEach(r -> System.out.printf("  t=%ss  HTTP %3s %s ms  catalog=%s%n", (Object[]) r));

    List<String> retries = new ArrayList<>();
    for (String line :
        compose("logs", "--no-log-prefix", "--since", since, "billing-service").split("\n")) {
      if (line.contains("call " + shortName + "/")) {
        retries.add(line.substring(11, 23) + " " + line.substring(line.indexOf("call ")));
      }
    }
    retries.sort(null);
    title("billing-service log: calls to the dead replica that were retried on another instance");
    retries.forEach(l -> System.out.println("  " + l));

    System.out.println(
        removedAt.get() != null
            ? String.format(
                "%n  Consul health check removed %s from passing instances after %.2f s",
                shortName, removedAt.get())
            : "\n  victim still listed as healthy");
    System.out.println(
        "  /api/chargers (Traefik, no retry) failed: "
            + gwRows.stream().filter(r -> !r[1].equals("200")).count()
            + " of "
            + gwRows.size());
    System.out.println(
        "  /api/trace (client-side LB with retry) failed: "
            + trRows.stream().filter(r -> !r[1].equals("200")).count()
            + " of "
            + trRows.size()
            + "; retried after hitting "
            + shortName
            + ": "
            + retries.size());
    title("docker start " + victim + "  (replica comes back and re-registers)");
    System.out.println("  " + docker("start", victim));
    for (int i = 0; i < 80 && !consulInstances("catalog-service").contains(shortName); i++) {
      sleep(0.5);
    }
    System.out.println(
        "  healthy catalog-service in Consul: " + consulInstances("catalog-service"));
  }

  static String fmt(double v) {
    return fmt(v, "%5.2f");
  }

  static String fmt(double v, String pattern) {
    return String.format(pattern, v);
  }

  /** Runs {@code body} every {@code period} seconds until {@code seconds} have passed since t0. */
  static Thread loop(double t0, double seconds, double period, Runnable body) {
    Thread t =
        new Thread(
            () -> {
              while (now() - t0 < seconds) {
                body.run();
                sleep(period);
              }
            });
    t.start();
    return t;
  }

  static void join(Thread... threads) {
    for (Thread t : threads) {
      try {
        t.join();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Pause every billing replica and watch booking-service's circuit breaker. */
  static void breaker() {
    int day = 400 + RND.nextInt(300);
    List<String> billing = replicas("billing-service");

    title("Billing healthy");
    attempt(day, 0);
    List<String> pause = new ArrayList<>(List.of("pause"));
    pause.addAll(billing);
    title("docker pause " + String.join(" ", billing) + "  (billing hangs: requests time out)");
    System.out.println("  " + docker(pause.toArray(new String[0])));
    for (int i = 1; i <= 8; i++) {
      attempt(day, i);
    }
    pause.set(0, "unpause");
    title(
        "docker unpause billing; wait 11 s (> wait duration in open state 10 s) -> half-open ->"
            + " closed");
    System.out.println("  " + docker(pause.toArray(new String[0])));
    sleep(11);
    for (int i = 9; i <= 11; i++) {
      attempt(day, i);
    }
  }

  static void attempt(int day, int i) {
    String[] s = slot(day + i, 10, 1);
    double t = now();
    Resp r =
        http(
            "POST",
            GATEWAY + "/api/bookings",
            obj("charger_id", "ch-001", "driver_id", "drv-cb", "start_at", s[0], "end_at", s[1]),
            null,
            15);
    double dt = (now() - t) * 1000;
    Map<String, Object> b = r.map();
    Object msg =
        b.get("error") != null
            ? b.get("error")
            : asMap(b.get("booking")).get("status") != null
                ? asMap(b.get("booking")).get("status")
                : b;
    System.out.printf(
        "  #%2d HTTP %d in %6.0f ms via %-18s %s%n",
        i, r.status(), dt, r.header("X-Instance"), msg);
  }

  /** RabbitMQ topology: exchange bindings, queues, DLQs, consumer counts (management API). */
  static void queues() {
    String auth = rabbitAuth();
    for (String ex : List.of("ev.events", "ev.dlx")) {
      title("Bindings of exchange " + ex);
      for (Object o :
          asList(
              http("GET", RABBIT + "/api/exchanges/%2F/" + ex + "/bindings/source", null, auth, 10)
                  .body())) {
        System.out.println(
            "  "
                + ex
                + " --["
                + asMap(o).get("routing_key")
                + "]--> "
                + asMap(o).get("destination"));
      }
    }
    title("Queues");
    for (Object o : asList(http("GET", RABBIT + "/api/queues/%2F", null, auth, 10).body())) {
      Map<String, Object> q = asMap(o);
      Map<String, Object> st = asMap(q.get("message_stats"));
      Map<String, Object> qa = asMap(q.get("arguments"));
      System.out.printf(
          "  %-30s consumers=%s  ready=%s  published=%s  delivered=%s  acked=%s%s%n",
          q.get("name"),
          q.get("consumers"),
          q.get("messages_ready"),
          st.getOrDefault("publish", 0),
          st.getOrDefault("deliver_get", 0),
          st.getOrDefault("ack", 0),
          qa.isEmpty() ? "" : "  args=" + qa);
    }
  }

  // ------------------------------------------------------------------ outbox and saga

  static final DateTimeFormatter HMS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

  static String clock() {
    return OffsetDateTime.now(ZoneOffset.UTC).format(HMS) + " UTC";
  }

  /** Runs SQL in a service database through psql inside the postgres container. */
  static String psql(String db, String sql) {
    return compose(
        "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-P", "pager=off", "-c", sql);
  }

  static void showSql(String db, String sql) {
    System.out.println("$ psql -d " + db + " -c \"" + sql + "\"");
    for (String line : psql(db, sql).split("\n")) {
      System.out.println("  " + line);
    }
  }

  /** Lines of a service's log (since a moment) that mention any of the given ids. */
  static void showLogs(String service, String since, List<String> ids, int max) {
    System.out.println("$ docker compose logs " + service + " | grep <ids>");
    int n = 0;
    for (String line : compose("logs", "--no-log-prefix", "--since", since, service).split("\n")) {
      if (ids.stream().anyMatch(line::contains)) {
        String text = line.length() > 11 ? line.substring(11) : line;
        System.out.println("  " + text.replaceAll("\\s+", " "));
        if (++n >= max) {
          break;
        }
      }
    }
    if (n == 0) {
      System.out.println("  (no lines)");
    }
  }

  static String since() {
    String s = Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.SECONDS).toString();
    sleep(0.1);
    return s;
  }

  static Map<String, Object> book(String chargerId, String driverId, String[] slot) {
    Resp r =
        show(
            "POST",
            "/api/bookings",
            obj(
                "charger_id",
                chargerId,
                "driver_id",
                driverId,
                "start_at",
                slot[0],
                "end_at",
                slot[1]));
    Map<String, Object> b = r.map();
    Map<String, Object> booking = asMap(b.get("booking"));
    if (r.status() == 201) {
      System.out.println(
          "  booking "
              + booking.get("id")
              + " status="
              + booking.get("status")
              + " amount="
              + booking.get("quote_total")
              + " event_id(booking.created)="
              + b.get("event_id")
              + "  at "
              + clock());
    } else {
      System.out.println("  " + b);
    }
    return b;
  }

  static Map<String, Object> bookingOf(String id) {
    return http("GET", GATEWAY + "/api/bookings/" + id).map();
  }

  /** Polls until the booking leaves Pending; prints the moment it happened. */
  static String waitSettled(String id, double t0, double timeout) {
    String status = "?";
    double deadline = now() + timeout;
    while (now() < deadline) {
      status = str(bookingOf(id).get("status"));
      if (!status.equals("Pending")) {
        break;
      }
      sleep(0.25);
    }
    Map<String, Object> b = bookingOf(id);
    System.out.printf(
        "  booking %s: Pending -> %s after %.2f s (%s)%s%n",
        id,
        b.get("status"),
        now() - t0,
        clock(),
        b.get("cancel_reason") != null ? "\n    cancel_reason: " + b.get("cancel_reason") : "");
    return status;
  }

  static String hms(Object iso) {
    return iso == null ? "-" : OffsetDateTime.parse(iso.toString()).format(HMS);
  }

  /** Saga log and outbox rows of a reservation (GET /api/bookings/{id}/saga). */
  static void showSaga(String id) {
    Map<String, Object> v = http("GET", GATEWAY + "/api/bookings/" + id + "/saga").map();
    System.out.println("$ GET /api/bookings/" + id + "/saga");
    System.out.println(
        "  status="
            + v.get("status")
            + (v.get("cancel_reason") != null ? "  cancel_reason=" + v.get("cancel_reason") : ""));
    System.out.println("  saga_log:");
    OffsetDateTime first = null;
    for (Object o : asList(v.get("saga_log"))) {
      Map<String, Object> s = asMap(o);
      OffsetDateTime at = OffsetDateTime.parse(str(s.get("at")));
      first = first == null ? at : first;
      System.out.printf(
          "    %s  +%6.2f s  %-34s %s%n",
          at.format(HMS),
          Duration.between(first, at).toMillis() / 1000.0,
          s.get("step"),
          str(s.get("detail")));
    }
    System.out.println("  outbox (booking-service):");
    for (Object o : asList(v.get("outbox"))) {
      Map<String, Object> e = asMap(o);
      Object pub = e.get("published_at");
      String delay =
          pub == null
              ? "NOT PUBLISHED"
              : String.format(
                  "published after %.2f s",
                  Duration.between(
                              OffsetDateTime.parse(str(e.get("occurred_at"))),
                              OffsetDateTime.parse(str(pub)))
                          .toMillis()
                      / 1000.0);
      System.out.printf(
          "    %-18s id=%s occurred %s  published %s  (%s)%n",
          e.get("event_type"), e.get("id"), hms(e.get("occurred_at")), hms(pub), delay);
    }
  }

  static void showPayments(String id) {
    System.out.println("$ GET /api/payments?booking_id=" + id);
    List<Object> items =
        asList(http("GET", GATEWAY + "/api/payments?booking_id=" + id).map().get("items"));
    if (items.isEmpty()) {
      System.out.println("  (no payment rows)");
    }
    for (Object o : items) {
      Map<String, Object> p = asMap(o);
      System.out.println(
          "  payment "
              + p.get("status")
              + " "
              + p.get("amount")
              + " "
              + p.get("currency")
              + (p.get("reason") != null ? "  reason=" + p.get("reason") : ""));
    }
  }

  static String rabbitAuth() {
    return Base64.getEncoder().encodeToString("ev:ev".getBytes(StandardCharsets.UTF_8));
  }

  static Map<String, Object> queue(String name) {
    return http("GET", RABBIT + "/api/queues/%2F/" + name, null, rabbitAuth(), 10).map();
  }

  /** the transactional outbox keeps events safe while the broker is down. */
  static void outbox() {
    String since = since();
    title("1. Outbox and inbox tables (booking DB)");
    showSql("booking", "\\d outbox");
    showSql("booking", "\\d processed_messages");

    title("2. Broker outage: docker compose stop rabbitmq");
    System.out.println(
        "  " + clock() + "  " + compose("stop", "rabbitmq").trim().replace("\n", "\n  "));

    title("3. Booking while RabbitMQ is down: the local transaction still commits");
    double t0 = now();
    Map<String, Object> b = book("ch-001", "drv-taras", slot(20 + RND.nextInt(300), 9, 2));
    String id = str(asMap(b.get("booking")).get("id"));
    String eventId = str(b.get("event_id"));
    sleep(2);
    showSql(
        "booking",
        "SELECT event_type, to_char(occurred_at, 'HH24:MI:SS.MS') AS occurred,"
            + " to_char(published_at, 'HH24:MI:SS.MS') AS published FROM outbox WHERE"
            + " payload->>'booking_id' = '"
            + id
            + "'");
    System.out.println("  booking status now: " + bookingOf(id).get("status"));

    title("4. docker compose start rabbitmq: the relay publishes the stored event");
    System.out.println(
        "  " + clock() + "  " + compose("start", "rabbitmq").trim().replace("\n", "\n  "));
    double deadline = now() + 60;
    while (now() < deadline
        && http("GET", RABBIT + "/api/overview", null, rabbitAuth(), 3).status() != 200) {
      sleep(0.5);
    }
    System.out.printf("  RabbitMQ API answers again after %.1f s since the booking%n", now() - t0);
    waitSettled(id, t0, 40);
    showLogs("booking-service", since, List.of("outbox relay"), 4);
    showSaga(id);

    title("5. At-least-once delivery: the same message arrives twice, the inbox drops it");
    System.out.println("  Simulate a relay crash after publishing but before marking the row:");
    showSql("booking", "UPDATE outbox SET published_at = NULL WHERE id = '" + eventId + "'");
    sleep(3);
    showSql(
        "booking",
        "SELECT event_type, to_char(published_at, 'HH24:MI:SS.MS') AS published FROM outbox WHERE"
            + " id = '"
            + eventId
            + "'");
    showLogs("billing-service", since, List.of(eventId, id), 6);
    showSql(
        "billing",
        "SELECT message_id, message_type, to_char(processed_at, 'HH24:MI:SS.MS') AS processed"
            + " FROM processed_messages WHERE message_id = '"
            + eventId
            + "'");
    showPayments(id);
    System.out.println("  booking status: " + bookingOf(id).get("status"));
  }

  /** billing's write throws -> retries -> DLQ -> booking compensates on the DLQ message. */
  static void dlq() {
    String since = since();
    Map<String, Object> before = queue("billing.booking-events.dlq");
    title("1. Booking for driver 'fault-drv-nazar': billing's INSERT INTO payments will throw");
    double t0 = now();
    Map<String, Object> b = book("ch-003", "fault-drv-nazar", slot(20 + RND.nextInt(300), 14, 3));
    String id = str(asMap(b.get("booking")).get("id"));
    String eventId = str(b.get("event_id"));
    waitSettled(id, t0, 40);
    sleep(1.5);

    title("2. billing-service (consumer): 3 attempts, each rolled back, then DEAD-LETTER");
    showLogs("billing-service", since, List.of(eventId, id), 10);

    title("3. booking-service (producer): DLQ consumer runs the compensating transaction");
    showLogs("booking-service", since, List.of(eventId, id), 10);

    title("4. Saga log and outbox of the reservation");
    showSaga(id);

    title("5. Billing after the saga: no hold, no payment event, compensation recorded");
    showPayments(id);
    showSql(
        "billing",
        "SELECT event_type, to_char(occurred_at, 'HH24:MI:SS.MS') AS occurred FROM outbox WHERE"
            + " payload->>'booking_id' = '"
            + id
            + "'");
    showSql(
        "billing",
        "SELECT message_type, to_char(processed_at, 'HH24:MI:SS.MS') AS processed FROM"
            + " processed_messages WHERE message_id = '"
            + eventId
            + "'");
    System.out.println(
        "  (no row for booking.created: the failed attempts rolled back their"
            + " inbox record too)");

    title("6. Dead-letter queue billing.booking-events.dlq (management API, stats every 5 s)");
    Object was = asMap(before.get("message_stats")).getOrDefault("deliver_get", 0);
    Map<String, Object> after = queue("billing.booking-events.dlq");
    for (int i = 0;
        i < 20 && was.equals(asMap(after.get("message_stats")).getOrDefault("deliver_get", 0));
        i++) {
      sleep(0.5);
      after = queue("billing.booking-events.dlq");
    }
    System.out.printf(
        "  messages delivered from the DLQ: %s -> %s, ready now: %s, consumers: %s%n",
        was,
        asMap(after.get("message_stats")).getOrDefault("deliver_get", 0),
        after.get("messages_ready"),
        after.get("consumers"));

    title("7. notification-service saw the whole story");
    showLogs("notification-service", since, List.of(id), 10);
  }

  /**
   * Billing's writes wait on a lock -> booking compensates on the saga timeout (30 s). With a
   * 45 s lock all three attempts fail (12 s lock_timeout each) and the message reaches the DLQ
   * late; with a 35 s lock the third attempt succeeds after the timeout, so the late hold must be
   * voided.
   */
  static void timeout(int lockSeconds) {
    String since = since();
    title(
        "1. Hold an EXCLUSIVE lock on billing.payments for "
            + lockSeconds
            + " s (a long maintenance job)");
    String lockSql =
        "BEGIN; LOCK TABLE payments IN EXCLUSIVE MODE; SELECT pg_sleep("
            + lockSeconds
            + "); COMMIT;";
    System.out.println("$ psql -d billing -c \"" + lockSql + "\" &   (started " + clock() + ")");
    Process lock;
    try {
      lock =
          new ProcessBuilder(
                  "docker",
                  "compose",
                  "exec",
                  "-T",
                  "postgres",
                  "psql",
                  "-U",
                  "postgres",
                  "-d",
                  "billing",
                  "-c",
                  lockSql)
              .directory(CODE_DIR.toFile())
              .redirectErrorStream(true)
              .start();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
    sleep(1.5);

    title("2. Booking for a normal driver: billing's write waits for the lock (lock_timeout 12 s)");
    double t0 = now();
    Map<String, Object> b = book("ch-001", "drv-oksana", slot(20 + RND.nextInt(300), 20, 2));
    String id = str(asMap(b.get("booking")).get("id"));
    String eventId = str(b.get("event_id"));
    waitSettled(id, t0, 60);

    title("3. Waiting until the lock is released and billing has settled (payment Voided)");
    double deadline = now() + 45;
    while (now() < deadline) {
      List<Object> items =
          asList(http("GET", GATEWAY + "/api/payments?booking_id=" + id).map().get("items"));
      if (!items.isEmpty() && "Voided".equals(str(asMap(items.get(0)).get("status")))) {
        break;
      }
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
    showLogs("billing-service", since, List.of(eventId, id), 12);

    title("5. booking-service (producer): saga timeout compensates; late messages change nothing");
    showLogs("booking-service", since, List.of(eventId, id), 10);

    title("6. Saga log and outbox of the reservation");
    showSaga(id);

    title("7. Billing after the saga");
    showPayments(id);
    showSql("billing", "SELECT event_type FROM outbox WHERE payload->>'booking_id' = '" + id + "'");
  }

  /** Many sagas at once on scaled services; checks the cross-service invariant at the end. */
  static void consistency(int n) {
    title(n + " bookings in parallel: normal / over the 1500 UAH limit / fault- driver");
    int base = 400 + RND.nextInt(3000);
    String[] kinds = {"normal", "normal", "normal", "over-limit", "fault"};
    Map<String, String> kindOf = new LinkedHashMap<>();
    List<Thread> threads = new ArrayList<>();
    Map<String, Integer> byInstance = new TreeMap<>();
    double t0 = now();
    for (int i = 0; i < n; i++) {
      final int k = i;
      Thread t =
          new Thread(
              () -> {
                String kind = kinds[k % kinds.length];
                String charger = kind.equals("over-limit") ? "ch-002" : "ch-001";
                String driver = kind.equals("fault") ? "fault-drv-" + k : "drv-" + k;
                int hours = kind.equals("over-limit") ? 8 : 2;
                String[] s = slot(base + k, 8, hours);
                Resp r =
                    http(
                        "POST",
                        GATEWAY + "/api/bookings",
                        obj(
                            "charger_id",
                            charger,
                            "driver_id",
                            driver,
                            "start_at",
                            s[0],
                            "end_at",
                            s[1]),
                        null,
                        15);
                synchronized (kindOf) {
                  if (r.status() == 201) {
                    kindOf.put(str(asMap(r.map().get("booking")).get("id")), kind);
                    byInstance.merge(r.header("X-Instance"), 1, Integer::sum);
                  } else {
                    System.out.println("  POST failed: HTTP " + r.status() + " " + r.body());
                  }
                }
              });
      threads.add(t);
      t.start();
      if (threads.size() % 6 == 0) {
        join(threads.toArray(new Thread[0]));
      }
    }
    join(threads.toArray(new Thread[0]));
    System.out.printf(
        "  created %d bookings in %.2f s; accepted by %s%n", kindOf.size(), now() - t0, byInstance);

    title("Driver cancels two confirmed bookings");
    double deadline = now() + 20;
    List<String> cancelled = new ArrayList<>();
    for (String id : kindOf.keySet()) {
      if (cancelled.size() == 2 || now() > deadline) {
        break;
      }
      if (kindOf.get(id).equals("normal")) {
        waitStatus(id, "Confirmed", 10);
        Resp r = http("POST", GATEWAY + "/api/bookings/" + id + "/cancel");
        System.out.println("  cancel " + id + " -> HTTP " + r.status());
        cancelled.add(id);
      }
    }

    title("Final state of every saga (booking DB vs billing DB)");
    Map<String, String> expected =
        Map.of("Confirmed", "Authorized", "Rejected", "Declined", "Cancelled", "Voided");
    Map<String, Integer> table = new TreeMap<>();
    List<String> violations = new ArrayList<>();
    deadline = now() + 45;
    while (true) {
      table.clear();
      violations.clear();
      for (Map.Entry<String, String> e : kindOf.entrySet()) {
        String bs = str(bookingOf(e.getKey()).get("status"));
        List<Object> items =
            asList(
                http("GET", GATEWAY + "/api/payments?booking_id=" + e.getKey()).map().get("items"));
        String ps = items.isEmpty() ? "none" : str(asMap(items.get(0)).get("status"));
        String kind = cancelled.contains(e.getKey()) ? "normal+cancel" : e.getValue();
        table.merge(String.format("%-14s booking=%-10s payment=%s", kind, bs, ps), 1, Integer::sum);
        if (!ps.equals(expected.get(bs))) {
          violations.add(e.getKey() + " booking=" + bs + " payment=" + ps);
        }
      }
      if (violations.isEmpty() || now() > deadline) {
        break;
      }
      sleep(1);
    }
    table.forEach((k, v) -> System.out.printf("  %-56s %3d%n", k, v));
    System.out.printf(
        "  invariant Confirmed<->Authorized, Rejected<->Declined, Cancelled<->Voided: %d of %d"
            + " sagas consistent, %d violation(s) (%.1f s after start)%n",
        kindOf.size() - violations.size(), kindOf.size(), violations.size(), now() - t0);
    violations.forEach(v -> System.out.println("  VIOLATION " + v));
  }

  /** Final contents of the outbox / inbox / saga tables. */
  static void tables() {
    title("booking DB");
    showSql(
        "booking",
        "SELECT status, cancel_reason IS NOT NULL AS has_reason, count(*) FROM"
            + " bookings GROUP BY 1, 2 ORDER BY 1");
    showSql(
        "booking",
        "SELECT left(coalesce(cancel_reason, '-'), 60) AS cancel_reason, count(*)"
            + " FROM bookings WHERE status = 'Cancelled' GROUP BY 1 ORDER BY 2 DESC");
    showSql(
        "booking",
        "SELECT event_type, count(*) AS rows, count(published_at) AS published"
            + " FROM outbox GROUP BY 1 ORDER BY 1");
    showSql(
        "booking",
        "SELECT message_type, count(*) FROM processed_messages GROUP BY 1 ORDER" + " BY 1");
    showSql("booking", "SELECT step, count(*) FROM saga_log GROUP BY 1 ORDER BY 2 DESC");
    title("billing DB");
    showSql("billing", "SELECT status, count(*) FROM payments GROUP BY 1 ORDER BY 1");
    showSql(
        "billing",
        "SELECT event_type, count(*) AS rows, count(published_at) AS published"
            + " FROM outbox GROUP BY 1 ORDER BY 1");
    showSql(
        "billing",
        "SELECT message_type, count(*) FROM processed_messages GROUP BY 1 ORDER" + " BY 1");
  }

  // ------------------------------------------------------------------ minimal JSON (the JDK has
  // none)

  static final class Json {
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
