package ua.evcharge.bookingagent;

import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import ua.evcharge.agents.a2a.A2a;
import ua.evcharge.agents.a2a.A2aServer;
import ua.evcharge.agents.api.EvApi;
import ua.evcharge.agents.guard.ToolPolicy;
import ua.evcharge.agents.llm.OpenAiCompatibleChatModel;

/** A2A server of the booking producer: Agent Card + JSON-RPC endpoint {@code POST /a2a}. */
@SpringBootApplication
@RestController
public class BookingAgentApplication {

  private final A2aServer a2a;

  public BookingAgentApplication() {
    String drivers = System.getenv().getOrDefault("AGENT_ALLOWED_DRIVERS", "");
    ToolPolicy policy = ToolPolicy.defaults();
    if (!drivers.isBlank()) {
      policy = policy.actingFor(new HashSet<>(Arrays.asList(drivers.split(","))));
    }
    this.a2a = new A2aServer(
        new BookingAgent(EvApi.fromEnv(),
            new OpenAiCompatibleChatModel(OpenAiCompatibleChatModel.configFromEnv()), policy),
        System.getenv("A2A_API_KEY"));
  }

  public static void main(String[] args) {
    SpringApplication.run(BookingAgentApplication.class, args);
  }

  /** The card's url is built from the Host the caller used, so it works inside and outside Docker. */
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
