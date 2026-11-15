package ua.evcharge.billing;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Service;
import ua.evcharge.lib.DomainException;
import ua.evcharge.lib.ServiceClient;

/** Price quotes: reads the charger from catalog-service (sync call) and estimates the cost. */
@Service
public class PricingService {

  static final double BOOKING_FEE = 15.00;

  /** Share of the rated power a car draws on average. */
  static final double LOAD_FACTOR = 0.6;

  /** A quote and the catalog-service replica that answered the charger lookup. */
  public record PricedQuote(String catalogInstance, Map<String, Object> quote) {}

  private final ServiceClient client;

  public PricingService(ServiceClient client) {
    this.client = client;
  }

  public PricedQuote quote(String chargerId, OffsetDateTime start, OffsetDateTime end) {
    if (!end.isAfter(start)) {
      throw DomainException.invalid("end_at must be after start_at");
    }
    ServiceClient.Response resp =
        client.get("catalog-service", "/api/chargers/" + chargerId, Map.of());
    if (resp.status() == 404) {
      throw DomainException.notFound("charger " + chargerId + " not found");
    }
    return new PricedQuote(resp.instanceName(), quote(resp.body(), start, end));
  }

  static double round2(double v) {
    return Math.round(v * 100) / 100.0;
  }

  static Map<String, Object> quote(JsonNode charger, OffsetDateTime start, OffsetDateTime end) {
    double hours = Duration.between(start, end).getSeconds() / 3600.0;
    double tariff = charger.get("tariff_per_kwh").asDouble();
    double kwh = round2(charger.get("power_kw").asDouble() * hours * LOAD_FACTOR);
    double energy = round2(kwh * tariff);
    Map<String, Object> q = new LinkedHashMap<>();
    q.put("quote_id", UUID.randomUUID().toString());
    q.put("charger_id", charger.get("id").asText());
    q.put("hours", round2(hours));
    q.put("tariff_per_kwh", tariff);
    q.put("estimated_kwh", kwh);
    q.put("energy_cost", energy);
    q.put("booking_fee", BOOKING_FEE);
    q.put("total", round2(energy + BOOKING_FEE));
    q.put("currency", "UAH");
    q.put("valid_until", OffsetDateTime.now(ZoneOffset.UTC).plusMinutes(10).toString());
    return q;
  }
}
