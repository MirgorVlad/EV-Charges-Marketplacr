package ua.evcharge.systemtest;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import ua.evcharge.systemtest.Http.Resp;

/**
 * The published endpoints of the stack, one method per call, grouped by who answers it.
 *
 * <pre>
 *   API gateway (Traefik)     http://localhost:8080/api/...   -> the four microservices
 *   Consul HTTP API           http://localhost:8500/v1/...    -> service registry, health checks
 *   Traefik API               http://localhost:8090/api/...   -> routers and server pools
 *   RabbitMQ management API   http://localhost:15672/api/...  -> exchanges, queues, DLQs (ev/ev)
 * </pre>
 */
final class Apis {

  static final String GATEWAY = "http://localhost:8080";
  static final String CONSUL = "http://localhost:8500";
  static final String TRAEFIK = "http://localhost:8090";
  static final String RABBIT = "http://localhost:15672";

  private Apis() {}

  /** Ordered JSON object from key/value pairs. */
  static Map<String, Object> object(Object... keysAndValues) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      m.put((String) keysAndValues[i], keysAndValues[i + 1]);
    }
    return m;
  }

  /**
   * Microservice endpoints through the gateway: Traefik matches the path prefix against the routes
   * it built from the Consul tags and forwards to one healthy replica (round-robin).
   */
  static final class Gateway {

    private Gateway() {}

    /** GET /api/chargers: list of charge points. */
    static Resp listChargers() {
      return Http.get(GATEWAY + "/api/chargers");
    }

    /** POST /api/chargers: charger + charger.registered in the outbox, one transaction. */
    static Resp createCharger(Map<String, Object> charger) {
      return Http.post(GATEWAY + "/api/chargers", charger);
    }

    /** PATCH /api/chargers/{id}: changes the tariff or status; emits charger.updated. */
    static Resp updateCharger(String chargerId, Map<String, Object> changes) {
      return Http.patch(GATEWAY + "/api/chargers/" + chargerId, changes);
    }

    /**
     * POST /api/bookings: sync calls to catalog and billing, then reservation in Pending +
     * booking.created in one local transaction (saga T1). 201, or 409 if the slot overlaps.
     */
    static Resp createBooking(String chargerId, String driverId, Slot slot) {
      return Http.post(
          GATEWAY + "/api/bookings",
          object(
              "charger_id", chargerId,
              "driver_id", driverId,
              "start_at", slot.start(),
              "end_at", slot.end()),
          15);
    }

    /** GET /api/bookings/{id}: reservation state (Pending, Confirmed, Rejected, Cancelled). */
    static Resp getBooking(String bookingId) {
      return Http.get(GATEWAY + "/api/bookings/" + bookingId);
    }

    /** GET /api/bookings/{id}/saga: reservation + its saga_log steps + its outbox rows. */
    static Resp getBookingSaga(String bookingId) {
      return Http.get(GATEWAY + "/api/bookings/" + bookingId + "/saga");
    }

    /** POST /api/bookings/{id}/cancel: Cancelled + booking.cancelled; billing voids the hold. */
    static Resp cancelBooking(String bookingId) {
      return Http.post(GATEWAY + "/api/bookings/" + bookingId + "/cancel", null);
    }

    /** GET /api/trace?msg=...: synchronous chain gateway -> booking -> billing -> catalog. */
    static Resp trace(String message, double timeoutSec) {
      return Http.get(GATEWAY + "/api/trace?msg=" + message, timeoutSec);
    }

    /** GET /api/payments?booking_id=...: holds of a booking (Authorized, Declined, Voided). */
    static Resp payments(String bookingId) {
      return Http.get(GATEWAY + "/api/payments?booking_id=" + bookingId);
    }

    /** Status of the first payment of a booking, or "none". */
    static String paymentStatus(String bookingId) {
      String status = payments(bookingId).text("items.0.status");
      return status == null ? "none" : status;
    }
  }

  /** Consul HTTP API: the registry every replica registers itself in. */
  static final class Consul {

    private Consul() {}

    /** GET /v1/health/service/{name}[?passing=true]: instances with their health checks. */
    static List<JsonNode> instances(String service, boolean onlyHealthy) {
      String url = CONSUL + "/v1/health/service/" + service + (onlyHealthy ? "?passing=true" : "");
      return Http.get(url).list("");
    }

    /** Replica names (Meta "instance", e.g. catalog-service-2) of the healthy instances. */
    static List<String> healthyReplicas(String service) {
      List<String> names = new ArrayList<>();
      for (JsonNode entry : instances(service, true)) {
        names.add(entry.path("Service").path("Meta").path("instance").asText());
      }
      names.sort(null);
      return names;
    }
  }

  /** Traefik API: what the gateway built from the Consul catalog. */
  static final class Traefik {

    private Traefik() {}

    /** GET /api/http/routers: routing rules and the service each one targets. */
    static List<JsonNode> routers() {
      return fromConsul(Http.get(TRAEFIK + "/api/http/routers").list(""));
    }

    /** GET /api/http/services: server pools (replica URLs) the gateway balances between. */
    static List<JsonNode> services() {
      return fromConsul(Http.get(TRAEFIK + "/api/http/services").list(""));
    }

    /** Number of servers in the pool of a service (e.g. "catalog-service"). */
    static int servers(String service) {
      return services().stream()
          .filter(s -> s.path("name").asText().startsWith(service + "@"))
          .mapToInt(s -> s.path("loadBalancer").path("servers").size())
          .sum();
    }

    /** Keeps entries made by the Consul Catalog provider (drops Traefik's internal ones). */
    private static List<JsonNode> fromConsul(List<JsonNode> entries) {
      return entries.stream()
          .filter(e -> "consulcatalog".equals(e.path("provider").asText()))
          .toList();
    }
  }

  /** RabbitMQ management API (basic auth ev/ev); vhost "/" is %2F in URLs. */
  static final class RabbitMq {

    private static final String LOGIN = "ev:ev";

    private RabbitMq() {}

    /** GET /api/exchanges/%2F/{exchange}/bindings/source: bound queues and routing keys. */
    static List<JsonNode> bindings(String exchange) {
      return Http.getWithLogin(
              RABBIT + "/api/exchanges/%2F/" + exchange + "/bindings/source", LOGIN, 10)
          .list("");
    }

    /** GET /api/queues/%2F: every queue with consumers, depth, message stats and arguments. */
    static List<JsonNode> queues() {
      return Http.getWithLogin(RABBIT + "/api/queues/%2F", LOGIN, 10).list("");
    }

    /** GET /api/queues/%2F/{name}: one queue. */
    static Resp queue(String name) {
      return Http.getWithLogin(RABBIT + "/api/queues/%2F/" + name, LOGIN, 10);
    }

    /** Messages delivered from a queue so far (refreshed by the broker every few seconds). */
    static long delivered(String queue) {
      return queue(queue).node("message_stats.deliver_get").asLong(0);
    }

    /** GET /api/overview answers 200 once the broker is up. */
    static boolean isUp() {
      return Http.getWithLogin(RABBIT + "/api/overview", LOGIN, 3).status() == 200;
    }
  }
}
