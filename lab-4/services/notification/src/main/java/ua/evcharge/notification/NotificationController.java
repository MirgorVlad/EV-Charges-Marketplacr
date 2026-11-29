package ua.evcharge.notification;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import ua.evcharge.lib.InstanceInfo;
import ua.evcharge.lib.Messaging;
import ua.evcharge.lib.Messaging.Envelope;

/** Notifications: consumes every domain event and keeps the latest ones in memory. */
@RestController
public class NotificationController {

  private static final Logger log = LoggerFactory.getLogger("ua.evcharge.notification-service");
  private static final Pattern FIELD = Pattern.compile("\\{(\\w+)}");

  static final Map<String, String> TEMPLATES =
      Map.of(
          "charger.registered", "Host {host_id}: charger {id} '{title}' is listed",
          "charger.updated", "Host {host_id}: charger {id} updated ({changed})",
          "booking.created",
              "Driver {driver_id}: booking {booking_id} on {charger_id} is pending payment"
                  + " ({amount} {currency})",
          "booking.confirmed",
              "Driver {driver_id}: booking {booking_id} on {charger_id} is CONFIRMED",
          "booking.rejected", "Driver {driver_id}: booking {booking_id} REJECTED ({reason})",
          "booking.cancelled", "Driver {driver_id}: booking {booking_id} cancelled ({reason})",
          "payment.authorized", "Driver {driver_id}: {amount} UAH held for booking {booking_id}",
          "payment.declined", "Driver {driver_id}: payment declined for booking {booking_id}",
          "payment.voided",
              "Driver {driver_id}: hold of {amount} UAH released for booking {booking_id}");

  private final InstanceInfo me;
  private final Messaging.Consumers consumers;
  private final Deque<Map<String, Object>> sent = new ArrayDeque<>();
  private final Map<String, Integer> stats = new TreeMap<>();

  public NotificationController(InstanceInfo me, Messaging.Consumers consumers) {
    this.me = me;
    this.consumers = consumers;
  }

  static String render(String template, Map<String, Object> data) {
    Matcher m = FIELD.matcher(template);
    StringBuilder sb = new StringBuilder();
    while (m.find()) {
      m.appendReplacement(sb, Matcher.quoteReplacement(String.valueOf(data.get(m.group(1)))));
    }
    m.appendTail(sb);
    return sb.toString();
  }

  @RabbitListener(queues = "notifications")
  public void onEvent(Message message) {
    consumers.handle(message, this::handle);
  }

  private synchronized void handle(Envelope e) {
    String text = render(TEMPLATES.getOrDefault(e.type(), "{}"), e.data());
    stats.merge(e.type(), 1, Integer::sum);
    Map<String, Object> item = new LinkedHashMap<>();
    item.put("type", e.type());
    item.put("message_id", e.messageId());
    item.put("from", e.source());
    item.put("text", text);
    sent.addLast(item);
    if (sent.size() > 200) {
      sent.removeFirst();
    }
    log.info("NOTIFY by={} type={} from={} :: {}", me.name(), e.type(), e.source(), text);
  }

  @GetMapping("/api/notifications")
  public synchronized Map<String, Object> list(@RequestParam(defaultValue = "20") int limit) {
    List<Map<String, Object>> latest = new ArrayList<>(sent);
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("instance", me.name());
    out.put("handled_by_this_instance", stats.values().stream().mapToInt(Integer::intValue).sum());
    out.put("by_type", new LinkedHashMap<>(stats));
    int from = Math.max(0, latest.size() - Math.max(0, limit));
    out.put("latest", latest.subList(from, latest.size()));
    return out;
  }
}
