package ua.evcharge.systemtest;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Narration of a scenario, as the demo client printed it: to the console and to {@code
 * <scenario.logs>/<Class>.<method>.log}, the evidence for the protocol. Scenarios run one at a
 * time, so one current log is enough.
 */
final class Report implements BeforeEachCallback, AfterEachCallback {

  private static final Path DIR =
      Path.of(System.getProperty("scenario.logs", "target/scenario-logs"));

  private static PrintWriter current;

  @Override
  public void beforeEach(ExtensionContext context) throws IOException {
    Files.createDirectories(DIR);
    String name =
        context.getRequiredTestClass().getSimpleName()
            + "."
            + context.getRequiredTestMethod().getName();
    current =
        new PrintWriter(
            Files.newBufferedWriter(DIR.resolve(name + ".log"), StandardCharsets.UTF_8), true);
    line("##### " + context.getDisplayName() + " (" + name + ")");
  }

  @Override
  public void afterEach(ExtensionContext context) {
    context
        .getExecutionException()
        .ifPresent(e -> line("\n!!! FAILED: " + e.getMessage().replace("\n", "\n    ")));
    if (current != null) {
      current.close();
      current = null;
    }
  }

  static synchronized void line(String text) {
    System.out.println(text);
    if (current != null) {
      current.println(text);
    }
  }

  static void printf(String format, Object... args) {
    String text = String.format(format, args);
    line(text.endsWith("\n") ? text.substring(0, text.length() - 1) : text);
  }

  static void title(String text) {
    line("\n=== " + text + " ===");
  }
}
