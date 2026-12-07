package io.github.vovten.eventflow.example.health;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Reports Kafka broker connectivity so a broker outage is visible in
 * {@code /actuator/health} instead of leaving health UP.
 */
@Component
public class KafkaHealthIndicator implements HealthIndicator, AutoCloseable {

    private final AdminClient adminClient;
    private final String servers;

    public KafkaHealthIndicator(ObjectProvider<EventFlowProperties> propertiesProvider) {
        this.servers = firstKafkaServers(propertiesProvider.getIfAvailable());
        this.adminClient = servers == null ? null : createAdminClient();
    }

    @Override
    public Health health() {
        if (adminClient == null) {
            return Health.unknown().withDetail("reason", "no Kafka transport configured").build();
        }
        try {
            adminClient.describeCluster().nodes().get(3, TimeUnit.SECONDS);
            return Health.up().withDetail("servers", servers).build();
        } catch (Exception error) {
            return Health.down(error).withDetail("servers", servers).build();
        }
    }

    private AdminClient createAdminClient() {
        Properties properties = new Properties();
        properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, servers);
        properties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "2000");
        properties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "3000");
        properties.put(AdminClientConfig.RETRIES_CONFIG, "0");
        return AdminClient.create(properties);
    }

    private static String firstKafkaServers(EventFlowProperties properties) {
        if (properties == null) {
            return null;
        }
        String fromPublisher = properties.getPublisher().getChannels().stream()
                .flatMap(channel -> channel.getTransports().stream())
                .filter(KafkaHealthIndicator::isKafkaTransport)
                .map(EventFlowProperties.TransportConfig::getServers)
                .filter(servers -> servers != null && !servers.isBlank())
                .findFirst()
                .orElse(null);
        if (fromPublisher != null) {
            return fromPublisher;
        }
        return properties.getDispatcher().getTransports().stream()
                .filter(KafkaHealthIndicator::isKafkaTransport)
                .map(EventFlowProperties.TransportConfig::getServers)
                .filter(servers -> servers != null && !servers.isBlank())
                .findFirst()
                .orElse(null);
    }

    private static boolean isKafkaTransport(EventFlowProperties.TransportConfig transport) {
        String name = transport.getName();
        return "kafka".equalsIgnoreCase(name) || "broadcast-kafka".equalsIgnoreCase(name);
    }

    @Override
    public void close() {
        if (adminClient != null) {
            adminClient.close(Duration.ofSeconds(2));
        }
    }
}
