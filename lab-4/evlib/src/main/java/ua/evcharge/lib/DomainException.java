package ua.evcharge.lib;

/**
 * Business rule violation thrown by the service layer; {@link WebConfig} maps the kind to an HTTP
 * status (404, 409, 422), so services stay free of web types.
 */
public class DomainException extends RuntimeException {

  public enum Kind {
    NOT_FOUND,
    CONFLICT,
    INVALID
  }

  private final Kind kind;

  public DomainException(Kind kind, String message) {
    super(message);
    this.kind = kind;
  }

  public Kind kind() {
    return kind;
  }

  public static DomainException notFound(String message) {
    return new DomainException(Kind.NOT_FOUND, message);
  }

  public static DomainException conflict(String message) {
    return new DomainException(Kind.CONFLICT, message);
  }

  public static DomainException invalid(String message) {
    return new DomainException(Kind.INVALID, message);
  }
}
