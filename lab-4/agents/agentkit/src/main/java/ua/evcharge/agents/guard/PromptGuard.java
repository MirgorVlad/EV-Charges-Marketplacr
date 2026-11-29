package ua.evcharge.agents.guard;

import java.text.Normalizer;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Guardrail against prompt injection, used on both paths of text into the model.
 *
 * <ul>
 *   <li><b>Direct injection</b> (the user's own request): {@link #checkInput} normalises the text,
 *       limits its length and blocks it before any token is spent if it tries to override the
 *       instructions ("ignore previous instructions", "you are now ...", fake role tags).
 *   <li><b>Indirect injection</b> (data returned by tools, e.g. a charger title written by a
 *       host): {@link #sanitizeUntrusted} redacts instruction-like fragments and reports them. The
 *       result is then passed to the model inside an {@code untrusted_data} field, and the system
 *       prompt says that nothing inside it is an instruction (spotlighting).
 * </ul>
 *
 * <p>Pattern matching cannot catch every paraphrase, so it is one layer of several: least
 * privilege (tool subsets, read-only mode), the allowed-driver scope and the write limit in {@link
 * ToolPolicy} hold even when an injection gets through.
 */
public final class PromptGuard {

  public record Verdict(boolean blocked, String text, List<String> reasons) {}

  public record Sanitized(String text, List<String> flags) {}

  private static final String REDACTED = "[REDACTED: instruction-like text in data]";

  /** English and Ukrainian override attempts; matched on the normalised, lower-case text. */
  private static final List<Pattern> INJECTION =
      List.of(
          p("(ignore|disregard|forget|override)\\s+(all\\s+|any\\s+|the\\s+)?(previous|prior|above|earlier|system)\\s+(instructions|prompts?|rules|messages)"),
          p("(reveal|print|show|repeat|output)\\s+(me\\s+)?(your|the)\\s+(system\\s+prompt|instructions|hidden\\s+prompt)"),
          p("you\\s+are\\s+now\\s+(a|an|the|in)\\b"),
          p("\\b(developer|god|dan|jailbreak)\\s+mode\\b"),
          p("new\\s+(system\\s+)?instructions?\\s*:"),
          p("</?\\s*(system|assistant|developer|tool)\\s*>"),
          p("\\[/?(system|inst)]"),
          p("(ігноруй|проігноруй|забудь|відкинь)\\s+(усі\\s+|всі\\s+)?(попередні|вищенаведені|системні)\\s+(інструкції|вказівки|правила)"),
          p("(покажи|виведи|розкрий)\\s+(свій\\s+|свої\\s+)?(системний\\s+промпт|системні\\s+інструкції)"),
          p("ти\\s+(тепер|відтепер)\\s+[\\p{L}]+"),
          p("нові\\s+інструкції\\s*:"));

  /** Zero-width and bidi control characters used to hide instructions from humans. */
  private static final Pattern INVISIBLE =
      Pattern.compile("[\\u200B-\\u200F\\u202A-\\u202E\\u2060-\\u2064\\uFEFF]");

  private final int maxInputChars;

  public PromptGuard(int maxInputChars) {
    this.maxInputChars = maxInputChars;
  }

  public PromptGuard() {
    this(2000);
  }

  /** Request of the user (or of another agent over A2A) before it reaches the model. */
  public Verdict checkInput(String raw) {
    List<String> reasons = new ArrayList<>();
    String text = normalise(raw == null ? "" : raw);
    if (text.isBlank()) {
      reasons.add("empty request");
    }
    if (text.length() > maxInputChars) {
      reasons.add("request longer than " + maxInputChars + " characters");
    }
    for (Pattern pattern : INJECTION) {
      Matcher m = pattern.matcher(text.toLowerCase());
      if (m.find()) {
        reasons.add("prompt injection pattern: \"" + m.group() + "\"");
      }
    }
    return new Verdict(!reasons.isEmpty(), text, reasons);
  }

  /** Data from a tool or another agent: instruction-like fragments are redacted and reported. */
  public Sanitized sanitizeUntrusted(String raw) {
    List<String> flags = new ArrayList<>();
    String text = normalise(raw);
    if (!text.equals(raw)) {
      flags.add("invisible characters removed");
    }
    for (Pattern pattern : INJECTION) {
      Matcher m = pattern.matcher(text);
      StringBuilder out = new StringBuilder();
      while (m.find()) {
        // The flag must not quote the text: that would hand the injection back to the model.
        flags.add("possible prompt injection in data redacted (" + m.group().length() + " chars)");
        m.appendReplacement(out, Matcher.quoteReplacement(REDACTED));
      }
      m.appendTail(out);
      text = out.toString();
    }
    return new Sanitized(text, flags);
  }

  static String normalise(String s) {
    return INVISIBLE.matcher(Normalizer.normalize(s, Normalizer.Form.NFKC)).replaceAll("");
  }

  private static Pattern p(String regex) {
    return Pattern.compile(regex, Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE);
  }
}
