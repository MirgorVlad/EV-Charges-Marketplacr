package ua.evcharge.agents.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import ua.evcharge.agents.AgentLoop;
import ua.evcharge.agents.Prompts;
import ua.evcharge.agents.a2a.A2a;
import ua.evcharge.agents.a2a.A2aClient;
import ua.evcharge.agents.api.EvApi;
import ua.evcharge.agents.guard.PromptGuard;
import ua.evcharge.agents.guard.TokenBudget;
import ua.evcharge.agents.guard.ToolPolicy;
import ua.evcharge.agents.llm.OpenAiCompatibleChatModel;
import ua.evcharge.agents.tools.EvTools;
import ua.evcharge.agents.tools.ToolGateway;
import ua.evcharge.agents.tools.ToolSpec;

/**
 * Command line of lab 4.
 *
 * <pre>
 *   java -jar fc-client/target/app.jar [chat] [options] "request"   function calling (task 1)
 *       --as-driver ID[,ID]   write tools act only for these drivers
 *       --budget N            token budget of the run (default AGENT_MAX_TOTAL_TOKENS or 20000)
 *       --style reasoning     system prompt for reasoning models
 *       --read-only           no write tools
 *       --show-messages       print the full message list sent to the model at the end
 *   java -jar app.jar tools                                         tool definitions (JSON)
 *   java -jar app.jar a2a-card URL                                  Agent Card of an A2A agent
 *   java -jar app.jar a2a-send URL [--data JSON] [--task ID --context ID] ["text"]
 * </pre>
 */
public final class EvAgentCli {

  private static final ObjectMapper PRETTY =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

  private EvAgentCli() {}

  public static void main(String[] argv) throws Exception {
    List<String> args = new ArrayList<>(Arrays.asList(argv));
    String cmd = args.isEmpty() ? "chat" : args.get(0);
    switch (cmd) {
      case "tools" -> tools();
      case "a2a-card" -> System.out.println(
          PRETTY.writeValueAsString(new A2aClient(apiKey(), Duration.ofSeconds(10))
              .fetchCard(args.get(1))));
      case "a2a-send" -> a2aSend(args.subList(1, args.size()));
      case "chat" -> chat(args.subList(1, args.size()));
      default -> chat(args);
    }
  }

  private static void tools() throws Exception {
    ArrayNode defs = PRETTY.createArrayNode();
    EvTools.all(EvApi.fromEnv()).stream().map(ToolSpec::openAiDefinition).forEach(defs::add);
    System.out.println(PRETTY.writeValueAsString(defs));
  }

  private static void chat(List<String> args) throws Exception {
    TokenBudget.Limits limits = TokenBudget.Limits.defaults();
    ToolPolicy policy = ToolPolicy.defaults();
    String style = System.getenv().getOrDefault("AGENT_PROMPT_STYLE", "standard");
    boolean showMessages = false;
    List<String> words = new ArrayList<>();
    for (int i = 0; i < args.size(); i++) {
      switch (args.get(i)) {
        case "--as-driver" -> policy =
            policy.actingFor(new HashSet<>(Arrays.asList(args.get(++i).split(","))));
        case "--budget" -> limits = limits.withTotal(Integer.parseInt(args.get(++i)));
        case "--style" -> style = args.get(++i);
        case "--read-only" -> policy = policy.withReadOnly(true);
        case "--show-messages" -> showMessages = true;
        default -> words.add(args.get(i));
      }
    }
    OpenAiCompatibleChatModel llm =
        new OpenAiCompatibleChatModel(OpenAiCompatibleChatModel.configFromEnv());
    if (!llm.config().configured()) {
      System.err.println("No LLM key: set LLM_API_KEY (or OPENAI_API_KEY / ANTHROPIC_API_KEY /"
          + " GEMINI_API_KEY), or LLM_BASE_URL of a local Ollama.");
      System.exit(2);
    }
    EvApi api = EvApi.fromEnv();
    PromptGuard guard = new PromptGuard();
    System.out.printf("model %s at %s | API %s | prompt style %s | budget %d tokens | drivers %s%s%n",
        llm.model(), llm.config().baseUrl(), api.baseUrl(), style, limits.maxTotalTokens(),
        policy.allowedDrivers().isEmpty() ? "any" : policy.allowedDrivers(),
        policy.readOnly() ? " | read-only" : "");
    String system = Prompts.forStyle(style, Prompts.ASSISTANT_ROLE);

    List<String> requests = new ArrayList<>();
    if (!words.isEmpty()) {
      requests.add(String.join(" ", words));
    }
    BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    while (true) {
      String request;
      if (!requests.isEmpty()) {
        request = requests.remove(0);
      } else if (words.isEmpty()) {
        System.out.print("\n> ");
        request = in.readLine();
        if (request == null || request.isBlank() || request.equals("exit")) {
          return;
        }
      } else {
        return;
      }
      System.out.println("\n[user] " + request);
      // A fresh gateway per request: write limit and rate limit count per request.
      ToolGateway gateway = new ToolGateway(EvTools.all(api), policy, guard);
      AgentLoop.Run run = new AgentLoop(llm, gateway, guard, limits, System.out::println)
          .run(system, request);
      System.out.println("\n[answer] " + run.answer());
      System.out.println("[stop] " + run.stop() + " | " + run.budget().summary());
      if (showMessages) {
        System.out.println(PRETTY.writeValueAsString(run.messages()));
      }
    }
  }

  private static void a2aSend(List<String> args) throws Exception {
    String url = args.get(0);
    String data = null;
    String task = null;
    String context = null;
    List<String> words = new ArrayList<>();
    for (int i = 1; i < args.size(); i++) {
      switch (args.get(i)) {
        case "--data" -> data = args.get(++i);
        case "--task" -> task = args.get(++i);
        case "--context" -> context = args.get(++i);
        default -> words.add(args.get(i));
      }
    }
    A2aClient client = new A2aClient(apiKey(), Duration.ofSeconds(120));
    JsonNode card = client.fetchCard(url);
    System.out.printf("agent: %s %s, skills %s, endpoint %s%n", card.path("name").asText(),
        card.path("version").asText(), A2aClient.skills(card), card.path("url").asText());
    List<ObjectNode> parts = new ArrayList<>();
    if (!words.isEmpty()) {
      parts.add(A2a.textPart(String.join(" ", words)));
    }
    if (data != null) {
      parts.add(A2a.dataPart(PRETTY.readTree(data)));
    }
    JsonNode result = client.send(card, parts, context, task);
    System.out.println(PRETTY.writeValueAsString(result));
  }

  private static String apiKey() {
    return System.getenv("A2A_API_KEY");
  }

}
