package ua.evcharge.billingagent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Duration;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import ua.evcharge.agents.a2a.A2a;
import ua.evcharge.agents.a2a.A2aClient;
import ua.evcharge.agents.a2a.A2aServer;
import ua.evcharge.agents.api.EvApi;
import ua.evcharge.agents.guard.ToolPolicy;
import ua.evcharge.agents.llm.OpenAiCompatibleChatModel;

/** A2A server of the billing consumer; also an A2A client of the booking producer. */
@SpringBootApplication
@RestController
public class BillingAgentApplication {

  private static final Logger log = LoggerFactory.getLogger("agent");

  private final A2aServer a2a;
  private final A2aClient client;
  private final String producerUrl;

  public BillingAgentApplication() {
    this.producerUrl = System.getenv().getOrDefault("BOOKING_AGENT_URL", "http://localhost:9101");
    this.client = new A2aClient(System.getenv("BOOKING_AGENT_API_KEY"), Duration.ofSeconds(120));
    this.a2a = new A2aServer(
        new BillingAgent(EvApi.fromEnv(),
            new OpenAiCompatibleChatModel(OpenAiCompatibleChatModel.configFromEnv()),
            ToolPolicy.defaults(), client, producerUrl),
        System.getenv("A2A_API_KEY"));
  }

  public static void main(String[] args) {
    SpringApplication.run(BillingAgentApplication.class, args);
  }

  /** Discovery at start-up: read the producer's Agent Card and log its skills. */
  @EventListener(ApplicationReadyEvent.class)
  public void discoverProducer() {
    try {
      JsonNode card = client.fetchCard(producerUrl);
      log.info("discovered A2A agent '{}' v{} at {}, skills {}", card.path("name").asText(),
          card.path("version").asText(), card.path("url").asText(), A2aClient.skills(card));
    } catch (RuntimeException e) {
      log.warn("EV Booking Agent not reachable yet at {}: {}", producerUrl, e.getMessage());
    }
  }

  @GetMapping(value = A2a.CARD_PATH, produces = MediaType.APPLICATION_JSON_VALUE)
  public ObjectNode card(HttpServletRequest req) {
    return a2a.card(A2aServer.baseUrl(req.getScheme(), req.getHeader("Host")));
  }

  @PostMapping(value = "/a2a", produces = MediaType.APPLICATION_JSON_VALUE)
  public ObjectNode rpc(@RequestBody String body,
      @RequestHeader(value = "X-API-Key", required = false) String key) {
    return a2a.handleHttp(body, key);
  }

  @GetMapping("/health")
  public Map<String, Object> health() {
    return Map.of("status", "UP");
  }
}
