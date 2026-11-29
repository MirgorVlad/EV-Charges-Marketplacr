package ua.evcharge.billing;

import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import ua.evcharge.lib.InstanceInfo;

/** Pricing and Billing HTTP API: price quotes and payment holds. */
@RestController
public class BillingController {

  private final PricingService pricing;
  private final PaymentService payments;
  private final InstanceInfo me;

  public BillingController(PricingService pricing, PaymentService payments, InstanceInfo me) {
    this.pricing = pricing;
    this.payments = payments;
    this.me = me;
  }

  @GetMapping("/api/quotes")
  public Map<String, Object> getQuote(
      @RequestParam("charger_id") String chargerId,
      @RequestParam("start_at") String startAt,
      @RequestParam("end_at") String endAt) {
    OffsetDateTime start;
    OffsetDateTime end;
    try {
      start = OffsetDateTime.parse(startAt);
      end = OffsetDateTime.parse(endAt);
    } catch (DateTimeParseException e) {
      throw new ResponseStatusException(
          HttpStatus.UNPROCESSABLE_ENTITY, "bad timestamp: " + e.getParsedString());
    }
    PricingService.PricedQuote q = pricing.quote(chargerId, start, end);
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    out.put("catalog_instance", q.catalogInstance());
    out.putAll(q.quote());
    return out;
  }

  @GetMapping("/api/payments")
  public Map<String, Object> payments(
      @RequestParam(name = "booking_id", required = false) UUID bookingId) {
    return Map.of("instance", me.name(), "items", payments.list(bookingId));
  }
}
