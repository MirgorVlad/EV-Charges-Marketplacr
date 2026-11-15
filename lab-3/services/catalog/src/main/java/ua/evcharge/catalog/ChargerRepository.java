package ua.evcharge.catalog;

import java.util.Optional;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.relational.core.sql.LockMode;
import org.springframework.data.relational.repository.Lock;
import org.springframework.data.repository.ListCrudRepository;
import org.springframework.data.repository.ListPagingAndSortingRepository;

public interface ChargerRepository
    extends ListCrudRepository<Charger, String>, ListPagingAndSortingRepository<Charger, String> {

  /** {@code SELECT ... FOR UPDATE}: the row stays locked until the transaction ends. */
  @Lock(LockMode.PESSIMISTIC_WRITE)
  Optional<Charger> findLockedById(String id);

  /** Transaction-level advisory lock, so replicas that start together do not seed twice. */
  @Query("SELECT true FROM pg_advisory_xact_lock(424243)")
  boolean lockForSeeding();
}
