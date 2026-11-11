package ua.evcharge.catalog;

import jakarta.annotation.PostConstruct;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import ua.evcharge.lib.InstanceInfo;
import ua.evcharge.lib.db.Database;

/** Charger Catalog: charge points that hosts list on the marketplace. */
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

  private static final List<Object[]> SEED =
      List.of(
          new Object[] {
            "ch-001",
            "host-olena",
            "Двір на Хрещатику",
            "Київ, вул. Хрещатик, 22",
            "Type2",
            22.0,
            9.50
          },
          new Object[] {
            "ch-002",
            "host-ivan",
            "Гараж на Оболоні",
            "Київ, просп. Героїв Сталінграда, 8",
            "CCS2",
            50.0,
            12.00
          },
          new Object[] {
            "ch-003",
            "host-olena",
            "Паркінг біля ТЦ",
            "Київ, вул. Антоновича, 176",
            "Type2",
            11.0,
            8.00
          });

  private static final String INSERT =
      "INSERT INTO chargers (id, host_id, title, address, connector_type,"
          + " power_kw, tariff_per_kwh) VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING RETURNING *";

  private final Database db;
  private final InstanceInfo me;

  public ChargerController(Database db, InstanceInfo me) {
    this.db = db;
    this.me = me;
  }

  /** Seed data; the advisory lock keeps replicas that start together from racing. */
  @PostConstruct
  void seed() {
    db.tx()
        .executeWithoutResult(
            s -> {
              db.jdbc().sql("SELECT pg_advisory_xact_lock(424243)").query().singleRow();
              for (Object[] row : SEED) {
                insert(row).ifPresent(created -> db.addEvent("charger.registered", created));
              }
            });
  }

  private Optional<Map<String, Object>> insert(Object[] values) {
    return db.jdbc().sql(INSERT).params(values).query().listOfRows().stream()
        .findFirst()
        .map(Database::row);
  }

  @GetMapping("/api/chargers")
  public Map<String, Object> list() {
    List<Map<String, Object>> rows =
        db.jdbc().sql("SELECT * FROM chargers ORDER BY id").query().listOfRows().stream()
            .map(Database::row)
            .toList();
    return Map.of("instance", me.name(), "items", rows);
  }

  @GetMapping("/api/chargers/{id}")
  public Map<String, Object> get(@PathVariable String id) {
    Map<String, Object> row =
        db.jdbc().sql("SELECT * FROM chargers WHERE id = ?").param(id).query().listOfRows().stream()
            .findFirst()
            .map(Database::row)
            .orElseThrow(
                () ->
                    new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "charger " + id + " not found"));
    return withInstance(row, null);
  }

  @PostMapping("/api/chargers")
  @ResponseStatus(HttpStatus.CREATED)
  public Map<String, Object> register(@Valid @RequestBody ChargerIn in) {
    return db.tx()
        .execute(
            s -> {
              Map<String, Object> row =
                  insert(
                          new Object[] {
                            in.id(),
                            in.hostId(),
                            in.title(),
                            in.address(),
                            in.connectorType(),
                            in.powerKw(),
                            in.tariffPerKwh()
                          })
                      .orElseThrow(
                          () ->
                              new ResponseStatusException(
                                  HttpStatus.CONFLICT, "charger " + in.id() + " already exists"));
              String eventId = db.addEvent("charger.registered", row);
              return withInstance(row, eventId);
            });
  }

  @PatchMapping("/api/chargers/{id}")
  public Map<String, Object> update(
      @PathVariable String id, @Valid @RequestBody ChargerPatch patch) {
    List<String> sets = new ArrayList<>();
    List<Object> args = new ArrayList<>();
    if (patch.tariffPerKwh() != null) {
      sets.add("tariff_per_kwh");
      args.add(patch.tariffPerKwh());
    }
    if (patch.status() != null) {
      sets.add("status");
      args.add(patch.status());
    }
    if (sets.isEmpty()) {
      throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "nothing to update");
    }
    args.add(id);
    String sql =
        "UPDATE chargers SET "
            + String.join(" = ?, ", sets)
            + " = ?, updated_at = now()"
            + " WHERE id = ? RETURNING *";
    return db.tx()
        .execute(
            s -> {
              Map<String, Object> row =
                  db.jdbc().sql(sql).params(args).query().listOfRows().stream()
                      .findFirst()
                      .map(Database::row)
                      .orElseThrow(
                          () ->
                              new ResponseStatusException(
                                  HttpStatus.NOT_FOUND, "charger " + id + " not found"));
              Map<String, Object> event = new LinkedHashMap<>(row);
              event.put("changed", String.join(", ", sets));
              String eventId = db.addEvent("charger.updated", event);
              return withInstance(row, eventId);
            });
  }

  private Map<String, Object> withInstance(Map<String, Object> row, String eventId) {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    if (eventId != null) {
      out.put("event_id", eventId);
    }
    out.putAll(row);
    return out;
  }
}
