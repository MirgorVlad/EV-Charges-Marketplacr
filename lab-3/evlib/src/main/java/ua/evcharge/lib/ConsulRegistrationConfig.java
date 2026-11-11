package ua.evcharge.lib;

import com.ecwid.consul.v1.agent.model.NewService;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.consul.discovery.ConsulDiscoveryProperties;
import org.springframework.cloud.consul.serviceregistry.ConsulRegistrationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Adds to the Spring Cloud Consul registration: a unique id per replica, the replica name in Meta,
 * a health check on the container IP and the Traefik tags that publish the service on the gateway.
 */
@Configuration
public class ConsulRegistrationConfig {

  private static final Logger log = LoggerFactory.getLogger("discovery");

  @Bean
  ConsulRegistrationCustomizer evRegistration(
      InstanceInfo me,
      ConsulDiscoveryProperties props,
      @Value("${TRAEFIK_RULE:}") String traefikRule) {
    return registration -> {
      NewService s = registration.getService();
      s.setId(me.instanceId());
      s.setAddress(me.ip());
      s.setPort(me.port());
      Map<String, String> meta = new HashMap<>(s.getMeta() == null ? Map.of() : s.getMeta());
      meta.put("instance", me.name());
      s.setMeta(meta);
      List<String> tags = new ArrayList<>();
      if (!traefikRule.isBlank()) {
        String svc = me.service();
        tags.add("traefik.enable=true");
        tags.add("traefik.http.routers." + svc + ".rule=" + traefikRule);
        tags.add("traefik.http.routers." + svc + ".entrypoints=web");
        tags.add("traefik.http.routers." + svc + ".service=" + svc);
      }
      s.setTags(tags);
      NewService.Check check = new NewService.Check();
      check.setHttp("http://" + me.ip() + ":" + me.port() + props.getHealthCheckPath());
      check.setInterval(props.getHealthCheckInterval());
      check.setTimeout(props.getHealthCheckTimeout());
      check.setDeregisterCriticalServiceAfter(props.getHealthCheckCriticalTimeout());
      s.setCheck(check);
      log.info(
          "registering {} as {} at {}:{} (instance {})",
          me.service(),
          me.instanceId(),
          me.ip(),
          me.port(),
          me.name());
    };
  }
}
