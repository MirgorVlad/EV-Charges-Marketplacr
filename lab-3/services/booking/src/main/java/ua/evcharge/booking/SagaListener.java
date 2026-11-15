package ua.evcharge.booking;

import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ua.evcharge.lib.Messaging;

/**
 * Inbound triggers of the booking saga: payment events, billing's dead-letter queue and the saga
 * timer. Each call goes through the transactional proxy of {@link BookingSaga}.
 */
@Component
public class SagaListener {

  private static final Logger log = LoggerFactory.getLogger("ua.evcharge.booking-service");

  static final String DLQ = "billing.booking-events.dlq";

  private final Messaging.Consumers consumers;
  private final BookingSaga saga;

  public SagaListener(Messaging.Consumers consumers, BookingSaga saga) {
    this.consumers = consumers;
    this.saga = saga;
  }

  @RabbitListener(queues = "booking.payment-events")
  public void onPaymentEvent(Message message) {
    consumers.handle(message, saga::onPaymentEvent);
  }

  @RabbitListener(queues = DLQ)
  public void onDeadLetter(Message message) {
    List<Map<String, ?>> death = message.getMessageProperties().getXDeathHeader();
    Map<String, ?> d = death == null || death.isEmpty() ? Map.of() : death.get(0);
    String why = "x-death reason=" + d.get("reason") + ", queue=" + d.get("queue");
    consumers.handle(message, e -> saga.onDeadLetter(e, why));
  }

  @Scheduled(fixedDelay = 1000, initialDelay = 5000)
  public void expirePending() {
    try {
      saga.expirePending();
    } catch (RuntimeException e) {
      log.error("saga timeout scan failed: {}", Messaging.rootMessage(e));
    }
  }
}
