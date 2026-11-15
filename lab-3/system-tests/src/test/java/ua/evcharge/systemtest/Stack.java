package ua.evcharge.systemtest;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import ua.evcharge.systemtest.Apis.Consul;
import ua.evcharge.systemtest.Apis.Traefik;

/** docker / docker compose command line, run in the lab folder (compose project "evcharge"). */
final class Stack {

  static final List<String> SERVICES =
      List.of("catalog-service", "booking-service", "billing-service", "notification-service");

  /** Folder with docker-compose.yml (set by surefire; the parent of system-tests otherwise). */
  static final Path LAB_DIR =
      Path.of(System.getProperty("lab.dir", "..")).toAbsolutePath().normalize();

  /** Replicas per service as last set by {@link #scale}; compose defaults to one. */
  private static final Map<String, Integer> SCALE = new LinkedHashMap<>();

  private static boolean started;

  private Stack() {}

  /**
   * Starts the stack once per test run ({@code docker compose up -d --build --wait}) unless every
   * service already has a healthy replica in Consul; images are rebuilt only if sources changed.
   */
  static synchronized void ensureUp() {
    if (started) {
      return;
    }
    if (!SERVICES.stream().allMatch(s -> !safeHealthy(s).isEmpty())) {
      Report.line("$ docker compose up -d --build --wait");
      Report.line(indent(compose("up", "-d", "--build", "--wait")));
    }
    for (String service : SERVICES) {
      SCALE.put(service, replicas(service).size());
    }
    awaitRegistered(SCALE);
    started = true;
  }

  /**
   * Scales services ({@code docker compose up -d --no-build --wait --scale ...}) and waits until
   * Consul lists exactly that many healthy replicas and Traefik balances over all of them.
   */
  static void scale(Map<String, Integer> replicas) {
    if (replicas.entrySet().stream().allMatch(e -> e.getValue().equals(SCALE.get(e.getKey())))) {
      return;
    }
    SCALE.putAll(replicas);
    List<String> args = new ArrayList<>(List.of("up", "-d", "--no-build", "--wait"));
    SCALE.forEach((service, n) -> args.addAll(List.of("--scale", service + "=" + n)));
    Report.line("$ docker compose " + String.join(" ", args));
    Report.line("  " + indent(compose(args.toArray(new String[0]))));
    awaitRegistered(SCALE);
  }

  /** Waits until every replica is healthy again, e.g. after a kill or pause. */
  static void awaitSteady() {
    awaitRegistered(SCALE);
  }

  private static void awaitRegistered(Map<String, Integer> replicas) {
    await("replicas registered in Consul and Traefik " + replicas)
        .atMost(Duration.ofSeconds(90))
        .pollInterval(Duration.ofSeconds(1))
        .until(
            () ->
                replicas.entrySet().stream()
                    .allMatch(
                        e ->
                            safeHealthy(e.getKey()).size() == e.getValue()
                                && Traefik.servers(e.getKey()) == e.getValue()));
    // The services' client-side load balancer caches the instance list for 2 s.
    Scenarios.sleep(3);
  }

  private static List<String> safeHealthy(String service) {
    try {
      return Consul.healthyReplicas(service);
    } catch (RuntimeException consulDown) {
      return List.of();
    }
  }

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

  /** Start point for {@link #logs}: one second ago, to be safe. */
  static String logsSince() {
    return Instant.now().minusSeconds(1).truncatedTo(ChronoUnit.SECONDS).toString();
  }

  /**
   * {@code docker compose logs --no-log-prefix [--since <time>] <service>}: log lines of all
   * replicas; each line starts with "yyyy-MM-dd HH:mm:ss.SSS".
   */
  static List<String> logs(String service, String since) {
    List<String> args = new ArrayList<>(List.of("logs", "--no-log-prefix"));
    if (since != null) {
      args.addAll(List.of("--since", since));
    }
    args.add(service);
    return List.of(compose(args.toArray(new String[0])).split("\n"));
  }

  /** Log lines of a service since a moment that contain every one of {@code fragments}. */
  static List<String> logLines(String service, String since, String... fragments) {
    return logs(service, since).stream()
        .filter(line -> Arrays.stream(fragments).allMatch(line::contains))
        .toList();
  }

  /**
   * Runs SQL in a service database as the postgres superuser (inspection only; the services use
   * their own roles): {@code docker compose exec postgres psql -d <db> -c <sql>}.
   */
  static String psql(String db, String sql) {
    return compose(
        "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-P", "pager=off", "-c", sql);
  }

  /** Single value of a query (unaligned, tuples only), e.g. a count. */
  static String psqlValue(String db, String sql) {
    return compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", db, "-tA", "-c", sql)
        .trim();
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

  static String indent(String multiline) {
    return multiline.trim().replace("\n", "\n  ");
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
    } catch (IOException e) {
      throw new IllegalStateException("cannot run " + command, e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static List<String> concat(List<String> head, String... tail) {
    List<String> all = new ArrayList<>(head);
    all.addAll(Arrays.asList(tail));
    return all;
  }
}
