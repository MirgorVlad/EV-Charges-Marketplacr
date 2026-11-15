package ua.evcharge.catalog;

import jakarta.annotation.PostConstruct;
import java.math.BigDecimal;
import java.util.List;
import org.springframework.stereotype.Component;

/** Demo chargers, inserted at startup before the replica registers in Consul. */
@Component
public class CatalogSeed {

  private static final List<Charger> SEED =
      List.of(
          Charger.listed(
              "ch-001",
              "host-olena",
              "Двір на Хрещатику",
              "Київ, вул. Хрещатик, 22",
              "Type2",
              new BigDecimal("22.0"),
              new BigDecimal("9.50")),
          Charger.listed(
              "ch-002",
              "host-ivan",
              "Гараж на Оболоні",
              "Київ, просп. Героїв Сталінграда, 8",
              "CCS2",
              new BigDecimal("50.0"),
              new BigDecimal("12.00")),
          Charger.listed(
              "ch-003",
              "host-olena",
              "Паркінг біля ТЦ",
              "Київ, вул. Антоновича, 176",
              "Type2",
              new BigDecimal("11.0"),
              new BigDecimal("8.00")));

  private final ChargerService chargers;

  public CatalogSeed(ChargerService chargers) {
    this.chargers = chargers;
  }

  /** Runs through the transactional proxy of the (already initialised) service. */
  @PostConstruct
  void seed() {
    chargers.seed(SEED);
  }
}
