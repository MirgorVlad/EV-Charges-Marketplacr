package ua.evcharge.billing;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.ListCrudRepository;
import org.springframework.data.repository.ListPagingAndSortingRepository;

public interface PaymentRepository
    extends ListCrudRepository<Payment, UUID>, ListPagingAndSortingRepository<Payment, UUID> {

  List<Payment> findByBookingId(UUID bookingId);

  /** Lock wait limit for the current transaction, e.g. {@code "12000ms"}. */
  @Query("SELECT set_config('lock_timeout', :timeout, true)")
  String setLockTimeout(String timeout);

  /**
   * Inserts the payment unless the booking already has one (a hold, or the tombstone of an earlier
   * cancellation); returns false in that case. The transaction stays usable either way.
   */
  @Modifying
  @Query(
      """
      INSERT INTO payments (id, booking_id, driver_id, amount, currency, status, reason)
      VALUES (:id, :bookingId, :driverId, :amount, :currency, :status, :reason)
      ON CONFLICT (booking_id) DO NOTHING""")
  boolean insertIfAbsent(
      UUID id,
      UUID bookingId,
      String driverId,
      BigDecimal amount,
      String currency,
      String status,
      String reason);

  /** Authorized -> Voided in one statement; empty if the booking has no authorized hold. */
  @Query(
      """
      UPDATE payments SET status = 'Voided', reason = :reason, updated_at = now()
      WHERE booking_id = :bookingId AND status = 'Authorized' RETURNING *""")
  Optional<Payment> voidAuthorized(UUID bookingId, String reason);
}
