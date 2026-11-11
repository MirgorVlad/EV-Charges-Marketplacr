package ua.evcharge.lib;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

/** RabbitMQ topology, event envelope, publisher with confirms and the consumer wrapper. */
@Configuration
public class Messaging {

  private static final Logger log = LoggerFactory.getLogger("messaging");

  public static final String EXCHANGE = "ev.events";

  /**
   * Queue -> routing keys. Every service declares the whole topology, so no event is lost if a
   * publisher starts before its consumers.
   */
  public static final Map<String, List<String>> QUEUES =
      Map.of(
          "billing.booking-events", List.of("booking.created", "booking.cancelled"),
          "booking.payment-events", List.of("payment.*"),
          "notifications", List.of("#"));

  @Bean
  Declarables topology() {
    TopicExchange exchange = new TopicExchange(EXCHANGE, true, false);
    List<Declarable> all = new ArrayList<>(List.of(exchange));
    QUEUES.forEach(
        (name, keys) -> {
          Queue queue = new Queue(name, true);
          all.add(queue);
          for (String key : keys) {
            Binding binding = BindingBuilder.bind(queue).to(exchange).with(key);
            all.add(binding);
          }
        });
    return new Declarables(all);
  }

  public record Envelope(
      String messageId, String type, String occurredAt, String source, Map<String, Object> data) {
    public String str(String key) {
      Object v = data.get(key);
      return v == null ? null : v.toString();
    }
  }

  @Component
  public static class EventBus {
    private final RabbitTemplate rabbit;
    private final ObjectMapper json;
    private final InstanceInfo me;

    public EventBus(RabbitTemplate rabbit, ObjectMapper json, InstanceInfo me) {
      this.rabbit = rabbit;
      this.json = json;
      this.me = me;
    }

    /** Throws if the broker does not confirm the batch within 5 s. */
    public void publishAll(List<Envelope> events) {
      rabbit.invoke(
          ops -> {
            for (Envelope e : events) {
              Envelope out =
                  new Envelope(e.messageId(), e.type(), e.occurredAt(), me.name(), e.data());
              MessageProperties props = new MessageProperties();
              props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
              props.setMessageId(e.messageId());
              props.setType(e.type());
              props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
              try {
                ops.send(EXCHANGE, e.type(), new Message(json.writeValueAsBytes(out), props));
              } catch (com.fasterxml.jackson.core.JsonProcessingException ex) {
                throw new IllegalStateException(ex);
              }
              log.info("PUBLISH {} id={}", e.type(), e.messageId());
            }
            ops.waitForConfirmsOrDie(5000);
            return null;
          });
    }
  }

  /** Consumer wrapper: a failing message is redelivered once, then dropped (no poison loop). */
  @Component
  public static class Consumers {
    private final ObjectMapper json;

    public Consumers(ObjectMapper json) {
      this.json = json;
    }

    public void handle(Message message, Consumer<Envelope> handler) {
      Envelope envelope;
      try {
        envelope = json.readValue(message.getBody(), Envelope.class);
      } catch (java.io.IOException e) {
        throw new AmqpRejectAndDontRequeueException("malformed message", e);
      }
      try {
        handler.accept(envelope);
      } catch (RuntimeException e) {
        log.error("handler failed for {}", envelope.messageId(), e);
        if (Boolean.TRUE.equals(message.getMessageProperties().getRedelivered())) {
          throw new AmqpRejectAndDontRequeueException("dropped after redelivery", e);
        }
        throw e;
      }
    }
  }

  /** Ordered map from key/value pairs. */
  public static Map<String, Object> data(Object... kv) {
    Map<String, Object> m = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put((String) kv[i], kv[i + 1]);
    }
    return m;
  }
}
