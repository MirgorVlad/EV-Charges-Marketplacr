package ua.evcharge.billing;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import ua.evcharge.lib.Messaging;

/**
 * AMQP entry point of the saga step: each delivery attempt runs {@link
 * PaymentService#onBookingEvent} in its own transaction; retries and dead-lettering are configured.
 */
@Component
public class BookingEventListener {

  private final Messaging.Consumers consumers;
  private final PaymentService payments;

  public BookingEventListener(Messaging.Consumers consumers, PaymentService payments) {
    this.consumers = consumers;
    this.payments = payments;
  }

  @RabbitListener(queues = "billing.booking-events")
  public void onBookingEvent(Message message) {
    consumers.handle(message, payments::onBookingEvent);
  }
}
