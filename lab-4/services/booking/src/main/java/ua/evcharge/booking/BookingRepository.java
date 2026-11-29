package ua.evcharge.booking;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.relational.core.sql.LockMode;
import org.springframework.data.relational.repository.Lock;
import org.springframework.data.repository.ListCrudRepository;

public interface BookingRepository extends ListCrudRepository<Booking, UUID> {

  /** {@code SELECT ... FOR UPDATE}: the row stays locked until the transaction ends. */
  @Lock(LockMode.PESSIMISTIC_WRITE)
  Optional<Booking> findLockedById(UUID id);

  /** Advisory lock per charger: serialises bookings of one charger across all replicas. */
  @Query("SELECT true FROM pg_advisory_xact_lock(hashtext(:chargerId))")
  boolean lockCharger(String chargerId);

  /** An active reservation of the charger that overlaps {@code [startAt, endAt)}. */
  @Query(
      """
      SELECT * FROM bookings
      WHERE charger_id = :chargerId AND status IN ('Pending', 'Confirmed')
        AND start_at < :endAt AND end_at > :startAt
      LIMIT 1""")
  Optional<Booking> findOverlapping(String chargerId, Instant startAt, Instant endAt);

  /** Search for the agents (ЛР4): optional filters, newest first, at most {@code limit} rows. */
  @Query(
      """
      SELECT * FROM bookings
      WHERE (CAST(:driverId AS text) IS NULL OR driver_id = :driverId)
        AND (CAST(:chargerId AS text) IS NULL OR charger_id = :chargerId)
        AND (CAST(:status AS text) IS NULL OR status = :status)
      ORDER BY created_at DESC LIMIT :limit""")
  List<Booking> search(String driverId, String chargerId, String status, int limit);

  /** Reservations Pending longer than the saga timeout; SKIP LOCKED lets every replica scan. */
  @Query(
      """
      SELECT * FROM bookings
      WHERE status = 'Pending' AND created_at < now() - :timeoutMs * interval '1 millisecond'
      ORDER BY created_at LIMIT :limit FOR UPDATE SKIP LOCKED""")
  List<Booking> lockExpiredPending(long timeoutMs, int limit);
}
