package ua.evcharge.lib;

/** Mapped to HTTP 503 by {@link WebConfig}. */
public class ServiceUnavailableException extends RuntimeException {

  private final String service;

  public ServiceUnavailableException(String service, String reason) {
    super(service + " unavailable: " + reason);
    this.service = service;
  }

  public String service() {
    return service;
  }
}
