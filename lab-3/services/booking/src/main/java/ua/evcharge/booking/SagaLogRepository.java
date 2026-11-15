package ua.evcharge.booking;

import java.util.List;
import java.util.UUID;
import org.springframework.data.repository.ListCrudRepository;

public interface SagaLogRepository extends ListCrudRepository<SagaStep, Long> {

  List<SagaStep.Entry> findByBookingIdOrderById(UUID bookingId);
}
