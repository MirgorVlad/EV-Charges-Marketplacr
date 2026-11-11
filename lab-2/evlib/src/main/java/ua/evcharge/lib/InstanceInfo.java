package ua.evcharge.lib;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Hashtable;
import javax.naming.Context;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.directory.DirContext;
import javax.naming.directory.InitialDirContext;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Identity of this replica: service name, container IP and a readable name such as {@code
 * catalog-service-2}. The name comes from a PTR query sent directly to Docker's DNS (127.0.0.11),
 * because the JVM resolver would return the container id from /etc/hosts.
 */
@Component
public class InstanceInfo {

  private final String service;
  private final String ip;
  private final int port;
  private final String name;

  public InstanceInfo(
      @Value("${spring.application.name}") String service,
      @Value("${server.port}") int port,
      @Value("${COMPOSE_PROJECT_NAME:evcharge}") String project) {
    this.service = service;
    this.port = port;
    this.ip = containerIp();
    this.name = replicaName(ip, project);
  }

  private static String containerIp() {
    try {
      return InetAddress.getLocalHost().getHostAddress();
    } catch (UnknownHostException e) {
      return "127.0.0.1";
    }
  }

  private static String replicaName(String ip, String project) {
    String host = "";
    try {
      host = dockerPtr(ip).split("\\.")[0];
    } catch (NamingException | RuntimeException e) {
      // not in Docker: fall back to the host name
    }
    if (host.isEmpty()) {
      try {
        return InetAddress.getLocalHost().getHostName();
      } catch (UnknownHostException e) {
        return ip;
      }
    }
    String prefix = project + "-";
    return host.startsWith(prefix) ? host.substring(prefix.length()) : host;
  }

  private static String dockerPtr(String ip) throws NamingException {
    String[] p = ip.split("\\.");
    String query = p[3] + "." + p[2] + "." + p[1] + "." + p[0] + ".in-addr.arpa";
    Hashtable<String, String> env = new Hashtable<>();
    env.put(Context.INITIAL_CONTEXT_FACTORY, "com.sun.jndi.dns.DnsContextFactory");
    env.put(Context.PROVIDER_URL, "dns://127.0.0.11");
    env.put("com.sun.jndi.dns.timeout.initial", "1000");
    env.put("com.sun.jndi.dns.timeout.retries", "1");
    DirContext ctx = new InitialDirContext(env);
    try {
      Attribute ptr = ctx.getAttributes(query, new String[] {"PTR"}).get("PTR");
      return ptr == null ? "" : ptr.get().toString();
    } finally {
      ctx.close();
    }
  }

  public String service() {
    return service;
  }

  public String ip() {
    return ip;
  }

  public int port() {
    return port;
  }

  public String name() {
    return name;
  }

  public String instanceId() {
    return service + "-" + ip;
  }
}
