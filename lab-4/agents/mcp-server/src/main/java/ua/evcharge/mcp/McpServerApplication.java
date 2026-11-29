package ua.evcharge.mcp;

import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.DefaultServerTransportSecurityValidator;
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider;
import io.modelcontextprotocol.server.transport.StdioServerTransportProvider;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.web.servlet.ServletRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ua.evcharge.agents.api.EvApi;

/**
 * Two transports:
 *
 * <ul>
 *   <li>Streamable HTTP (default): Spring Boot, endpoint {@code POST/GET/DELETE /mcp};
 *   <li>stdio ({@code --stdio}): no Spring, JSON-RPC on stdin/stdout, logs on stderr — the host
 *       (Claude Desktop, MCP Inspector, IDE) starts the process itself.
 * </ul>
 */
@SpringBootApplication
@RestController
public class McpServerApplication {

  public static void main(String[] args) throws InterruptedException {
    if (Arrays.asList(args).contains("--stdio")
        || "stdio".equalsIgnoreCase(System.getenv("MCP_TRANSPORT"))) {
      McpSyncServer server = new EvMcpServer(EvApi.fromEnv(), EvMcpServer.policyFromEnv())
          .build(McpServer.sync(new StdioServerTransportProvider(EvMcpServer.MAPPER)));
      Runtime.getRuntime().addShutdownHook(new Thread(server::closeGracefully));
      new CountDownLatch(1).await();
      return;
    }
    SpringApplication.run(McpServerApplication.class, args);
  }

  @Bean
  HttpServletStreamableServerTransportProvider mcpTransport(
      @Value("${mcp.allowed-origins}") List<String> origins) {
    return HttpServletStreamableServerTransportProvider.builder()
        .jsonMapper(EvMcpServer.MAPPER)
        .mcpEndpoint("/mcp")
        // Guardrail: DNS-rebinding protection (browser pages of other origins are refused)
        // and a cap on the request size.
        .securityValidator(DefaultServerTransportSecurityValidator.builder()
            .allowedOrigins(origins).build())
        .maxRequestSize(64 * 1024)
        .keepAliveInterval(Duration.ofSeconds(30))
        .build();
  }

  @Bean
  ServletRegistrationBean<HttpServletStreamableServerTransportProvider> mcpServlet(
      HttpServletStreamableServerTransportProvider transport) {
    ServletRegistrationBean<HttpServletStreamableServerTransportProvider> bean =
        new ServletRegistrationBean<>(transport, "/mcp");
    bean.setAsyncSupported(true);
    return bean;
  }

  @Bean(destroyMethod = "closeGracefully")
  McpSyncServer mcpServer(HttpServletStreamableServerTransportProvider transport) {
    return new EvMcpServer(EvApi.fromEnv(), EvMcpServer.policyFromEnv())
        .build(McpServer.sync(transport));
  }

  @GetMapping("/health")
  Map<String, Object> health() {
    return Map.of("status", "UP", "mcp_endpoint", "/mcp");
  }
}
