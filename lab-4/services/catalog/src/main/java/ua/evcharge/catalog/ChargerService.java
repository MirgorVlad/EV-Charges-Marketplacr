package ua.evcharge.catalog;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Sort;
import org.springframework.data.jdbc.core.JdbcAggregateOperations;
import org.springframework.data.relational.core.conversion.DbActionExecutionException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ua.evcharge.lib.DomainException;
import ua.evcharge.lib.db.Database;

/** Charger catalog: every change and its outbox event are committed in one transaction. */
@Service
public class ChargerService {

  /** A saved charger and the id of the event it produced. */
  public record Change(Charger charger, String eventId) {}

  private final ChargerRepository chargers;
  private final JdbcAggregateOperations aggregates;
  private final Database db;

  public ChargerService(
      ChargerRepository chargers, JdbcAggregateOperations aggregates, Database db) {
    this.chargers = chargers;
    this.aggregates = aggregates;
    this.db = db;
  }

  @Transactional(readOnly = true)
  public List<Charger> list() {
    return chargers.findAll(Sort.by("id"));
  }

  @Transactional(readOnly = true)
  public Charger get(String id) {
    return chargers.findById(id).orElseThrow(() -> notFound(id));
  }

  /** Inserts the chargers that do not exist yet; replicas that start together do not race. */
  @Transactional
  public void seed(List<Charger> seed) {
    chargers.lockForSeeding();
    for (Charger charger : seed) {
      if (!chargers.existsById(charger.id())) {
        db.addEvent("charger.registered", aggregates.insert(charger));
      }
    }
  }

  @Transactional
  public Change register(Charger charger) {
    Charger saved;
    try {
      // insert, not save: the id is assigned by the host, so save() would UPDATE.
      saved = aggregates.insert(charger);
    } catch (DbActionExecutionException e) {
      if (e.getCause() instanceof DuplicateKeyException) {
        throw DomainException.conflict("charger " + charger.id() + " already exists");
      }
      throw e;
    }
    return new Change(saved, db.addEvent("charger.registered", saved));
  }

  /** Changes the tariff and/or status; null leaves a field as it is. */
  @Transactional
  public Change update(String id, BigDecimal tariffPerKwh, String status) {
    List<String> changed = new ArrayList<>();
    if (tariffPerKwh != null) {
      changed.add("tariff_per_kwh");
    }
    if (status != null) {
      changed.add("status");
    }
    if (changed.isEmpty()) {
      throw DomainException.invalid("nothing to update");
    }
    Charger current = chargers.findLockedById(id).orElseThrow(() -> notFound(id));
    Charger updated = chargers.save(current.with(tariffPerKwh, status));
    Map<String, Object> event = db.toMap(updated);
    event.put("changed", String.join(", ", changed));
    return new Change(updated, db.addEvent("charger.updated", event));
  }

  private static DomainException notFound(String id) {
    return DomainException.notFound("charger " + id + " not found");
  }
}
