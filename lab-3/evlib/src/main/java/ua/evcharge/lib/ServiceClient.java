package ua.evcharge.lib;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.LoadBalancerClient;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * Calls another service by name: healthy instances from Consul, client-side round-robin, one retry
 * on the next instance and a per-service circuit breaker.
 */
@Component
public class ServiceClient {

  private static final Logger log = LoggerFactory.getLogger("discovery");

  private static final Duration CONNECT_TIMEOUT = Duration.ofMillis(500);

  /** Per attempt; must cover a downstream retry (connect timeout + a fast call). */
  private static final Duration TIMEOUT = Duration.ofSeconds(2);

  public record Response(int status, JsonNode body, ServiceInstance instance) {
    public String instanceName() {
      return ServiceClient.instanceName(instance);
    }
  }

  private final LoadBalancerClient loadBalancer;
  private final InstanceInfo me;
  private final ObjectMapper json;
  private final RestClient http;
  private final CircuitBreakerRegistry breakers;

  public ServiceClient(LoadBalancerClient loadBalancer, InstanceInfo me, ObjectMapper json) {
    this.loadBalancer = loadBalancer;
    this.me = me;
    this.json = json;
    HttpClient jdk =
        HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(CONNECT_TIMEOUT)
            .build();
    JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(jdk);
    factory.setReadTimeout(TIMEOUT);
    this.http = RestClient.builder().requestFactory(factory).build();
    // Closed -> Open after 3 consecutive failures; Half-open after 10 s; one probe call.
    this.breakers =
        CircuitBreakerRegistry.of(
            CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(3)
                .minimumNumberOfCalls(3)
                .failureRateThreshold(100)
                .waitDurationInOpenState(Duration.ofSeconds(10))
                .permittedNumberOfCallsInHalfOpenState(1)
                .build());
  }

  public static String instanceName(ServiceInstance i) {
    return i.getMetadata().getOrDefault("instance", i.getInstanceId());
  }

  public CircuitBreaker breaker(String service) {
    return breakers.circuitBreaker(service);
  }

  public Response get(String service, String path, Map<String, String> params) {
    CircuitBreaker breaker = breaker(service);
    if (!breaker.tryAcquirePermission()) {
      throw new ServiceUnavailableException(service, "circuit open");
    }
    long start = System.nanoTime();
    String lastError = "unknown";
    ServiceInstance previous = null;
    for (int attempt = 0; attempt < 2; attempt++) {
      ServiceInstance inst = loadBalancer.choose(service);
      if (inst == null) {
        breaker.onError(
            elapsed(start), TimeUnit.NANOSECONDS, new IllegalStateException("no instances"));
        throw new ServiceUnavailableException(service, "no healthy instances in Consul");
      }
      if (previous != null && previous.getInstanceId().equals(inst.getInstanceId())) {
        break; // only one instance: nothing to retry on
      }
      previous = inst;
      try {
        Response resp = call(inst, path, params);
        if (resp.status() >= 500) {
          lastError = instanceName(inst) + ": HTTP " + resp.status();
          continue;
        }
        breaker.onSuccess(elapsed(start), TimeUnit.NANOSECONDS);
        return resp;
      } catch (ResourceAccessException e) {
        lastError = instanceName(inst) + ": " + rootCause(e).getClass().getSimpleName();
        log.warn("call {}{} failed: {}", instanceName(inst), path, lastError);
      }
    }
    breaker.onError(elapsed(start), TimeUnit.NANOSECONDS, new IllegalStateException(lastError));
    throw new ServiceUnavailableException(
        service, lastError + "; breaker " + breaker.getState().name().toLowerCase());
  }

  private Response call(ServiceInstance inst, String path, Map<String, String> params) {
    // Expanded as URI variables so that '+' in "+02:00" gets encoded.
    UriComponentsBuilder b =
        UriComponentsBuilder.fromUri(URI.create("http://" + inst.getHost() + ":" + inst.getPort()))
            .path(path);
    Map<String, String> vars = new LinkedHashMap<>();
    params.forEach(
        (k, v) -> {
          b.queryParam(k, "{" + k + "}");
          vars.put(k, v);
        });
    URI uri = b.encode().buildAndExpand(vars).toUri();
    return http.get()
        .uri(uri)
        .header("X-Caller", me.name())
        .exchange(
            (req, res) -> {
              byte[] raw = res.getBody().readAllBytes();
              JsonNode body = raw.length == 0 ? json.createObjectNode() : json.readTree(raw);
              return new Response(res.getStatusCode().value(), body, inst);
            });
  }

  private static long elapsed(long start) {
    return System.nanoTime() - start;
  }

  private static Throwable rootCause(Throwable t) {
    while (t.getCause() != null && t.getCause() != t) {
      t = t.getCause();
    }
    return t;
  }
}
