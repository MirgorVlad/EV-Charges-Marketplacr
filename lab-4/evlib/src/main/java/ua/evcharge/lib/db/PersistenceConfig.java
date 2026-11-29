package ua.evcharge.lib.db;

import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.jdbc.repository.config.EnableJdbcRepositories;

/**
 * Spring Data JDBC repositories of evlib ({@code ua.evcharge.lib.db}) and of the service ({@code
 * ua.evcharge.<name>}). Boot alone would scan only the application's package, so evlib's outbox
 * and inbox repositories would be missed. Active only in services that have Spring Data JDBC.
 */
@Configuration
@ConditionalOnClass(name = "org.springframework.data.jdbc.repository.config.EnableJdbcRepositories")
@EnableJdbcRepositories(basePackages = "ua.evcharge")
public class PersistenceConfig {}
