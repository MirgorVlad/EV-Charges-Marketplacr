package ua.evcharge.lib;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Health check for Consul and one hop of the synchronous trace chain. */
@RestController
public class RuntimeController {

  private final InstanceInfo me;
  private final ServiceClient client;
  private final ObjectMapper json;

  public RuntimeController(InstanceInfo me, ServiceClient client, ObjectMapper json) {
    this.me = me;
    this.client = client;
    this.json = json;
  }

  @GetMapping("/health")
  public Map<String, String> health() {
    return Map.of("status", "UP", "service", me.service(), "instance", me.name());
  }

  @GetMapping("/internal/trace")
  public Map<String, Object> internalTrace(
      HttpServletRequest request,
      @RequestParam String msg,
      @RequestParam(defaultValue = "") String chain) {
    List<String> next = Arrays.stream(chain.split(",")).filter(s -> !s.isBlank()).toList();
    return trace(request, msg, next);
  }

  /** Appends this service to {@code msg} and calls the next service of {@code chain}. */
  public Map<String, Object> trace(HttpServletRequest request, String msg, List<String> chain) {
    Map<String, Object> hop = new LinkedHashMap<>();
    hop.put("service", me.service());
    hop.put("instance", me.name());
    hop.put("address", me.ip() + ":" + me.port());
    hop.put(
        "protocol",
        request.getProtocol() + " " + request.getMethod() + " " + request.getRequestURI());
    String caller = request.getHeader("X-Caller");
    if (caller == null) {
      caller =
          request.getHeader("X-Forwarded-For") != null
              ? "client via api-gateway"
              : "client (direct)";
    }
    hop.put("caller", caller);
    String message = msg + " -> " + me.service() + "[" + me.name() + "]";

    List<Object> hops = new ArrayList<>();
    hops.add(hop);
    Map<String, Object> result = new LinkedHashMap<>();
    if (chain.isEmpty()) {
      result.put("message", message);
      result.put("hops", hops);
      return result;
    }
    String target = chain.get(0);
    ServiceClient.Response resp =
        client.get(
            target,
            "/internal/trace",
            Map.of("msg", message, "chain", String.join(",", chain.subList(1, chain.size()))));
    hop.put(
        "next",
        target
            + " resolved via Consul /v1/health/service/"
            + target
            + " -> "
            + resp.instanceName()
            + " ("
            + resp.instance().getHost()
            + ":"
            + resp.instance().getPort()
            + "), client-side round-robin");
    JsonNode data = resp.body();
    data.get("hops").forEach(h -> hops.add(json.convertValue(h, Map.class)));
    result.put("message", data.get("message").asText());
    result.put("hops", hops);
    return result;
  }
}
