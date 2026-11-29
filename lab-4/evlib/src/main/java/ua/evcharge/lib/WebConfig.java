package ua.evcharge.lib;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.server.ResponseStatusException;

/** X-Instance response header and JSON error bodies. */
public final class WebConfig {

  private WebConfig() {}

  @Component
  public static class InstanceHeaderFilter extends OncePerRequestFilter {
    private final InstanceInfo me;

    public InstanceHeaderFilter(InstanceInfo me) {
      this.me = me;
    }

    @Override
    protected void doFilterInternal(
        HttpServletRequest req, HttpServletResponse res, FilterChain chain)
        throws ServletException, IOException {
      res.setHeader("X-Instance", me.name());
      chain.doFilter(req, res);
    }
  }

  @RestControllerAdvice
  public static class Errors {
    private final InstanceInfo me;

    public Errors(InstanceInfo me) {
      this.me = me;
    }

    @ExceptionHandler(ServiceUnavailableException.class)
    ResponseEntity<Map<String, Object>> unavailable(ServiceUnavailableException e) {
      return body(HttpStatus.SERVICE_UNAVAILABLE, "error", e.getMessage());
    }

    @ExceptionHandler(DomainException.class)
    ResponseEntity<Map<String, Object>> domain(DomainException e) {
      HttpStatus status =
          switch (e.kind()) {
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
            case CONFLICT -> HttpStatus.CONFLICT;
            case INVALID -> HttpStatus.UNPROCESSABLE_ENTITY;
          };
      return body(status, "detail", e.getMessage());
    }

    @ExceptionHandler(ResponseStatusException.class)
    ResponseEntity<Map<String, Object>> status(ResponseStatusException e) {
      return body(HttpStatus.valueOf(e.getStatusCode().value()), "detail", e.getReason());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    ResponseEntity<Map<String, Object>> invalid(MethodArgumentNotValidException e) {
      String detail =
          e.getBindingResult().getAllErrors().stream()
              .map(err -> err.getDefaultMessage())
              .collect(Collectors.joining("; "));
      return body(HttpStatus.UNPROCESSABLE_ENTITY, "detail", detail);
    }

    private ResponseEntity<Map<String, Object>> body(HttpStatus status, String key, String text) {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put(key, text);
      m.put("instance", me.name());
      return ResponseEntity.status(status).body(m);
    }
  }
}
