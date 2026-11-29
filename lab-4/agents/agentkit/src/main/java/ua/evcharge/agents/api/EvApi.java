package ua.evcharge.agents.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.StringJoiner;

/**
 * REST client of the marketplace (ЛР1–3) through the API gateway. This is the client the LLM is
 * allowed to use: every tool of {@code EvTools} is one method here.
 *
 * <p>Errors are not thrown: a 4xx/5xx answer comes back as a {@link Result} with the status and
 * the JSON body, so the model can read "409 slot overlaps booking ..." and react to it.
 */
public final class EvApi {

  /** Status code and JSON body of one call; status 0 means the gateway could not be reached. */
  public record Result(int status, JsonNode body) {
    public boolean ok() {
      return status >= 200 && status < 300;
    }
  }

  private static final ObjectMapper JSON = new ObjectMapper();

  private final String base;
  private final HttpClient http;
  private final Duration timeout;

  public EvApi(String gatewayUrl) {
    this(gatewayUrl, Duration.ofSeconds(15));
  }

  public EvApi(String gatewayUrl, Duration timeout) {
    this.base = gatewayUrl.endsWith("/") ? gatewayUrl.substring(0, gatewayUrl.length() - 1) : gatewayUrl;
    this.timeout = timeout;
    this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
  }

  /** {@code EV_API_URL}, default {@code http://localhost:8080} (the Traefik gateway). */
  public static EvApi fromEnv() {
    String url = System.getenv().getOrDefault("EV_API_URL", "http://localhost:8080");
    return new EvApi(url);
  }

  public String baseUrl() {
    return base;
  }

  // ---- catalog-service ----

  /** GET /api/chargers. */
  public Result listChargers() {
    return get("/api/chargers", Map.of());
  }

  /** GET /api/chargers/{id}. */
  public Result getCharger(String chargerId) {
    return get("/api/chargers/" + path(chargerId), Map.of());
  }

  // ---- billing-service ----

  /** GET /api/quotes?charger_id&start_at&end_at: price of a slot (kWh × tariff + fee). */
  public Result quote(String chargerId, String startAt, String endAt) {
    return get(
        "/api/quotes", params("charger_id", chargerId, "start_at", startAt, "end_at", endAt));
  }

  /** GET /api/payments?booking_id: holds of a booking (Authorized, Declined, Voided). */
  public Result payments(String bookingId) {
    return get("/api/payments", params("booking_id", bookingId));
  }

  // ---- booking-service ----

  /** GET /api/bookings?driver_id&charger_id&status&limit (added in ЛР4). */
  public Result searchBookings(String driverId, String chargerId, String status, Integer limit) {
    return get(
        "/api/bookings",
        params(
            "driver_id", driverId,
            "charger_id", chargerId,
            "status", status,
            "limit", limit == null ? null : limit.toString()));
  }

  /** GET /api/bookings/{id}. */
  public Result getBooking(String bookingId) {
    return get("/api/bookings/" + path(bookingId), Map.of());
  }

  /** GET /api/bookings/{id}/saga: reservation + saga_log + outbox rows. */
  public Result bookingSaga(String bookingId) {
    return get("/api/bookings/" + path(bookingId) + "/saga", Map.of());
  }

  /** POST /api/bookings: Pending + booking.created in the outbox (saga T1). */
  public Result createBooking(String chargerId, String driverId, String startAt, String endAt) {
    ObjectNode body = JSON.createObjectNode();
    body.put("charger_id", chargerId);
    body.put("driver_id", driverId);
    body.put("start_at", startAt);
    body.put("end_at", endAt);
    return send("POST", "/api/bookings", body);
  }

  /** POST /api/bookings/{id}/cancel: Cancelled + booking.cancelled (billing voids the hold). */
  public Result cancelBooking(String bookingId) {
    return send("POST", "/api/bookings/" + path(bookingId) + "/cancel", null);
  }

  // ---- notification-service ----

  /** GET /api/notifications?limit: latest notifications built from the domain events. */
  public Result notifications(int limit) {
    return get("/api/notifications", params("limit", Integer.toString(limit)));
  }

  // ---- plumbing ----

  private Result get(String path, Map<String, String> query) {
    StringJoiner q = new StringJoiner("&");
    query.forEach((k, v) -> q.add(k + "=" + URLEncoder.encode(v, StandardCharsets.UTF_8)));
    String url = base + path + (q.length() == 0 ? "" : "?" + q);
    return exchange(HttpRequest.newBuilder(URI.create(url)).GET());
  }

  private Result send(String method, String path, JsonNode body) {
    HttpRequest.BodyPublisher publisher =
        body == null
            ? HttpRequest.BodyPublishers.noBody()
            : HttpRequest.BodyPublishers.ofString(body.toString());
    return exchange(
        HttpRequest.newBuilder(URI.create(base + path))
            .header("Content-Type", "application/json")
            .method(method, publisher));
  }

  private Result exchange(HttpRequest.Builder request) {
    try {
      HttpResponse<String> res =
          http.send(
              request.timeout(timeout).header("Accept", "application/json").build(),
              HttpResponse.BodyHandlers.ofString());
      return new Result(res.statusCode(), parse(res.body()));
    } catch (IOException e) {
      return new Result(0, error("gateway unreachable: " + e.getMessage()));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return new Result(0, error("interrupted"));
    }
  }

  private static JsonNode parse(String body) {
    if (body == null || body.isBlank()) {
      return JSON.createObjectNode();
    }
    try {
      return JSON.readTree(body);
    } catch (IOException e) {
      return error(body.length() > 300 ? body.substring(0, 300) : body);
    }
  }

  private static JsonNode error(String message) {
    return JSON.createObjectNode().put("detail", message);
  }

  /** Path segment; ids are validated by the tool schemas before they get here. */
  private static String path(String segment) {
    return URLEncoder.encode(segment, StandardCharsets.UTF_8);
  }

  /** Query parameters from key/value pairs; null values are skipped. */
  private static Map<String, String> params(String... kv) {
    Map<String, String> m = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      if (kv[i + 1] != null) {
        m.put(kv[i], kv[i + 1]);
      }
    }
    return m;
  }
}
