package ua.evcharge.agents.tools;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Guardrail "validation of tool arguments": checks the arguments the model produced against the
 * tool's JSON Schema (the subset {@link Schema} emits) before anything reaches the REST API.
 * Models do hallucinate fields, mix up types and invent ids; such a call is refused with a list
 * of errors that goes back to the model so it can correct itself.
 */
public final class ArgValidator {

  private ArgValidator() {}

  public static List<String> validate(JsonNode schema, JsonNode args) {
    List<String> errors = new ArrayList<>();
    if (args == null || !args.isObject()) {
      errors.add("arguments must be a JSON object");
      return errors;
    }
    JsonNode props = schema.path("properties");
    for (JsonNode req : schema.path("required")) {
      JsonNode v = args.get(req.asText());
      if (v == null || v.isNull() || (v.isTextual() && v.asText().isBlank())) {
        errors.add("missing required argument '" + req.asText() + "'");
      }
    }
    Iterator<Map.Entry<String, JsonNode>> fields = args.fields();
    while (fields.hasNext()) {
      Map.Entry<String, JsonNode> f = fields.next();
      JsonNode def = props.get(f.getKey());
      if (def == null) {
        if (!schema.path("additionalProperties").asBoolean(true)) {
          errors.add("unknown argument '" + f.getKey() + "'");
        }
        continue;
      }
      if (!f.getValue().isNull()) {
        checkValue(f.getKey(), def, f.getValue(), errors);
      }
    }
    return errors;
  }

  private static void checkValue(String name, JsonNode def, JsonNode v, List<String> errors) {
    String type = def.path("type").asText();
    switch (type) {
      case "string" -> {
        if (!v.isTextual()) {
          errors.add(name + ": expected string");
          return;
        }
        String s = v.asText();
        if (def.has("maxLength") && s.length() > def.get("maxLength").asInt()) {
          errors.add(name + ": longer than " + def.get("maxLength").asInt() + " characters");
        }
        if (def.has("pattern") && !Pattern.compile(def.get("pattern").asText()).matcher(s).matches()) {
          errors.add(name + ": '" + clip(s) + "' does not match " + def.get("pattern").asText());
        }
        if (def.has("enum")) {
          boolean found = false;
          for (JsonNode e : def.get("enum")) {
            found |= e.asText().equals(s);
          }
          if (!found) {
            errors.add(name + ": must be one of " + def.get("enum"));
          }
        }
        if ("date-time".equals(def.path("format").asText())) {
          try {
            OffsetDateTime.parse(s);
          } catch (DateTimeParseException e) {
            errors.add(name + ": not an ISO-8601 date-time with offset: '" + clip(s) + "'");
          }
        }
      }
      case "integer", "number" -> {
        if (!v.isNumber() || ("integer".equals(type) && !v.canConvertToExactIntegral())) {
          errors.add(name + ": expected " + type);
          return;
        }
        double d = v.asDouble();
        if (def.has("minimum") && d < def.get("minimum").asDouble()) {
          errors.add(name + ": below minimum " + def.get("minimum"));
        }
        if (def.has("maximum") && d > def.get("maximum").asDouble()) {
          errors.add(name + ": above maximum " + def.get("maximum"));
        }
      }
      case "boolean" -> {
        if (!v.isBoolean()) {
          errors.add(name + ": expected boolean");
        }
      }
      default -> {
        // Other types are not used by the tools.
      }
    }
  }

  private static String clip(String s) {
    return s.length() > 60 ? s.substring(0, 60) + "…" : s;
  }
}
