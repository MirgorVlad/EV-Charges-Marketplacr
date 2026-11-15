package ua.evcharge.systemtest;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Base of the scenario tests: the stack is started once (if it is not running) and every scenario
 * narrates into its own log. Scenarios run in {@code @Order}, so replicas are scaled up step by step
 * and not back and forth. The stack is left running afterwards ({@code docker compose down -v}).
 */
@ExtendWith(Report.class)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
abstract class SystemTest {

  @BeforeAll
  static void stackIsUp() {
    Stack.ensureUp();
  }
}
