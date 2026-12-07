package io.github.vovten.eventflow.example.health;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Locale;

/**
 * Detects a PostgreSQL primary that has been switched to read-only mode.
 * <p>
 * {@code DataSourceHealthIndicator} only runs {@code SELECT 1}, so it stays UP
 * while writes fail. This indicator checks
 * {@code default_transaction_read_only} on the actual connection.
 */
@Component
public class DatabaseWriteHealthIndicator implements HealthIndicator {

    private final DataSource dataSource;

    public DatabaseWriteHealthIndicator(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public Health health() {
        try (Connection connection = dataSource.getConnection()) {
            String product = connection.getMetaData().getDatabaseProductName();
            if (product != null && product.toLowerCase(Locale.ROOT).contains("postgres")) {
                try (Statement statement = connection.createStatement();
                     ResultSet result = statement.executeQuery("SHOW default_transaction_read_only")) {
                    if (result.next() && "on".equalsIgnoreCase(result.getString(1))) {
                        return Health.down()
                                .withDetail("database", product)
                                .withDetail("readOnly", true)
                                .build();
                    }
                }
            }
            return Health.up().withDetail("database", product).build();
        } catch (Exception error) {
            return Health.down(error).build();
        }
    }
}
