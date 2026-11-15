package ua.evcharge.catalog;

import java.math.BigDecimal;
import java.time.Instant;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;
import ua.evcharge.lib.db.Database;

/** Charge point listed by a host (table {@code chargers}). */
@Table("chargers")
public record Charger(
    @Id String id,
    String hostId,
    String title,
    String address,
    String connectorType,
    BigDecimal powerKw,
    BigDecimal tariffPerKwh,
    String status,
    Instant updatedAt) {

  /** A newly listed charger: Available. */
  public static Charger listed(
      String id,
      String hostId,
      String title,
      String address,
      String connectorType,
      BigDecimal powerKw,
      BigDecimal tariffPerKwh) {
    return new Charger(
        id,
        hostId,
        title,
        address,
        connectorType,
        powerKw,
        tariffPerKwh,
        "Available",
        Database.now());
  }

  /** Copy with the given tariff and status; null keeps the current value. */
  public Charger with(BigDecimal newTariff, String newStatus) {
    return new Charger(
        id,
        hostId,
        title,
        address,
        connectorType,
        powerKw,
        newTariff != null ? newTariff : tariffPerKwh,
        newStatus != null ? newStatus : status,
        Database.now());
  }
}
