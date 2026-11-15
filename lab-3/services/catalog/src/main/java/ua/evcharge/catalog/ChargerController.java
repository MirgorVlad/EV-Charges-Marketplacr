package ua.evcharge.catalog;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import ua.evcharge.lib.InstanceInfo;
import ua.evcharge.lib.db.Database;

/** Charger Catalog HTTP API: charge points that hosts list on the marketplace. */
@RestController
public class ChargerController {

  record ChargerIn(
      @Pattern(regexp = "^ch-[0-9a-z-]+$") String id,
      @NotBlank String hostId,
      @NotBlank String title,
      @NotBlank String address,
      @Pattern(regexp = "Type2|CCS2|CHAdeMO") String connectorType,
      @Positive @DecimalMax("350") double powerKw,
      @Positive double tariffPerKwh) {}

  record ChargerPatch(
      @Positive Double tariffPerKwh, @Pattern(regexp = "Available|OutOfService") String status) {}

  private final ChargerService chargers;
  private final Database db;
  private final InstanceInfo me;

  public ChargerController(ChargerService chargers, Database db, InstanceInfo me) {
    this.chargers = chargers;
    this.db = db;
    this.me = me;
  }

  @GetMapping("/api/chargers")
  public Map<String, Object> list() {
    return Map.of("instance", me.name(), "items", chargers.list());
  }

  @GetMapping("/api/chargers/{id}")
  public Map<String, Object> get(@PathVariable String id) {
    return withInstance(chargers.get(id), null);
  }

  @PostMapping("/api/chargers")
  @ResponseStatus(HttpStatus.CREATED)
  public Map<String, Object> register(@Valid @RequestBody ChargerIn in) {
    ChargerService.Change change =
        chargers.register(
            Charger.listed(
                in.id(),
                in.hostId(),
                in.title(),
                in.address(),
                in.connectorType(),
                BigDecimal.valueOf(in.powerKw()),
                BigDecimal.valueOf(in.tariffPerKwh())));
    return withInstance(change.charger(), change.eventId());
  }

  @PatchMapping("/api/chargers/{id}")
  public Map<String, Object> update(
      @PathVariable String id, @Valid @RequestBody ChargerPatch patch) {
    ChargerService.Change change =
        chargers.update(
            id,
            patch.tariffPerKwh() == null ? null : BigDecimal.valueOf(patch.tariffPerKwh()),
            patch.status());
    return withInstance(change.charger(), change.eventId());
  }

  private Map<String, Object> withInstance(Charger charger, String eventId) {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    if (eventId != null) {
      out.put("event_id", eventId);
    }
    out.putAll(db.toMap(charger));
    return out;
  }
}
